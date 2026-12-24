# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``rollback``: prepare the target to take the application's writes (requirements 18, 19-14,
20-16~19; design §11).

    rollback              in a terminal: the checks, then the questions of the whole rollback
                          (verify now, force, the reason, the word rollback; D36); on a frozen
                          target whose rollback did not finish, what is left and the word
                          rollback to finish it. Without a terminal, or with --json: the dry run
    rollback --dry-run    the rehearsal (S44): every check, the trust report and the plan, timed,
                          recorded in cutback_log as a dry run whatever the verdict; asks nothing
                          and changes nothing else. On a frozen target: what is left, nothing
                          recorded
    rollback --apply      refuses while a check fails (unless --force), then:
                         freeze -> advance sequences / AUTO_INCREMENT -> restore triggers.
                          In a terminal it shows the checks first and asks only the word
                          rollback (the flags answer the rest; the 2026-12-09 CLI benchmark,
                          rank 9); with --yes, or without a terminal, it asks nothing; with
                          --json, or its output piped, at a terminal it is refused (exit 2)
    rollback --verify     with any of them: compares every table as one of the checks; it asks
                          nothing, with or without a terminal (2026-12-18)
    rollback --wait TIME  alone in a terminal: when every failed check is one time alone heals
                          (the writes, the lag; D10), checks again every 10s for up to TIME, then
                          asks the same questions; it accepts nothing for you (D12)

The forms that may freeze (the terminal's flow, ``--apply``, the finish of an interrupted
rollback; D5) hold the rollback lock and its row while they run (``meta/operation``): a second
rollback, or one while a teardown runs, is refused, and ``dfr``, status and a resync see it,
with its phase. The dry run takes neither.

The freeze comes first (D37): once it commits no replicator write can commit, so the
sequence values are computed from data that no longer changes and a restored trigger never
fires for a replicated change. Every later step is safe to repeat; ``rollback --apply`` on a
target whose rollback did not finish completes whatever is left, and on one whose rollback
finished changes nothing and writes no new row.

``--force`` accepts what the checks found, not the checks by name (D95): right before the
freeze the quick checks run again, and anything worse (replication stopped since the lag was
accepted, application writes arriving again, more holds, dead letters or incomplete transactions, a
resync started since the checks or the interrupted one they found running again) refuses even with
``--force``: it accepts a resync the checks found running, not another one. A target that is
not the cluster the first init recorded refuses even with ``--force`` (exit 2); one the server
cannot tell apart from another cluster is a failed check that ``--force`` accepts (in a
terminal, typing ``force``).

Every change committed in DSQL after the freeze stays there, so the "writes" check fails while
application changes still arrive. A dry run runs while the application writes: there it is a
look (``--json``: its item carries ``"on_apply": "fail"``), and the dry run passes (D41).

The screens follow the shared renderer (``report.py``): by default the verdict, what needs a
look with its commands, the plan and ``next:``; with ``--verbose`` the title, every check, the
trust report's facts and its per-table rows; ``--json`` has everything.

Exit codes: 0 when ``--apply`` would proceed (the dry run) or succeeded; 1 when a check fails or
an apply step failed; 2 when the target is another cluster; declined at a question: the dry
run's code (D36), 0 before the checks.
"""

from __future__ import annotations

import contextlib
import dataclasses
import getpass
import io
import json
import math
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from functools import partial
from itertools import groupby
from typing import Any, Literal, NamedTuple, Optional, TextIO, Union

from .. import __version__, activity, host_state, systemd
from ..apply.replication import load_catalogs
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.model import Classification
from ..meta import (cutback_log, dlq, dlq_purge, hold, init_record, ledger, lease, operation, resync_run, schema, trust,
                    verify_log)
from ..meta.dlq_purge import Purge
from ..meta.trust import TableTrust
from ..runnable import (Command, config_set, config_show, dfr, dlq_list_command, shown, stop_command,
                        tables_command, transactions_show_command)
from ..services import Services
from ..supervisor import canary
from ..supervisor.catalog_refresh import CatalogState, columns_not_replicated
from ..supervisor.gc import cutoff_ns, get_status
from ..supervisor.health import STALE_CACHE_SECONDS
from ..target import identity, integrity, sequences, triggers
from ..target.db import TargetDb
from . import prompt, status_cmd, verify_cmd
from .admin_meta import freeze_owner, named_target, refuse_placeholder
from .live_line import LiveLine, Steps, terminal as is_terminal
from .output import (WIDTH, Check, Checklist, apart, blocker_row, cells, command_lines, count, details_lines,
                     format_duration, look_row, next_block, plain, preview_header, preview_rows, prose_lines,
                     section_lines, skeleton, state_line, when)
from .output import listed as and_more
from .report import Fact, Report, render_json, render_text
from .prompt import GO, Gate, confirm_question

# rollback: no flag (in a terminal D36's flow, which asks; otherwise the dry run); dry-run: the flag
# (always the dry run: it asks nothing and records its row, S44); apply.
Mode = Literal["rollback", "dry-run", "apply"]
SCHEMA_VERSION = 1
BASELINE_KEY = "baseline"
MAX_TABLE_ROWS = 50
# Watermark GC deletes watermarks older than now - Kinesis retention - 8 days. Kinesis keeps
# records for 24 hours at least, so no cutoff GC used was newer than the one for 24 hours.
SHORTEST_KINESIS_RETENTION = timedelta(hours=24)
# Where the guide says to stop the application's writes before a rollback (cited by its title).
STOP_WRITES_SECTION = "getting started, Rolling back to Aurora"
# When it passes: the replicator counts rows by the clock minute and writes its status every minute,
# and the check's ``→ passes from about 14:35 UTC`` line says when (D11; it said "wait three
# minutes" before the CLI benchmark of 2026-12-09, rank 6).
WRITES_ACTION = (f"stop the application's writes to DSQL ({STOP_WRITES_SECTION}) and check again once it passes, "
                 "or accept them with --force (changes committed in DSQL after the freeze stay there)")
# A resync in progress: the wait that ends by itself once status says READY, at most status
# --wait's longest (batch B's review, B-C4; --watch held the terminal until Ctrl-C). A rollback's
# --wait does not wait for a resync: it passes by no time the checks can tell.
RESYNC_WAIT = dfr("status", "--wait", "--timeout", "24h")
# rollback --wait (D12): how often it looks again, and its bounds (main's parser holds them too).
WAIT_EVERY = 10.0
WAIT_SHORTEST, WAIT_LONGEST = 30.0, 30 * 60.0
# The quick checks' labels (``_quick_checks``): the items a look during --wait replaces.
_QUICK_LABELS = ("lag", "writes", "holds", "dead letters", "transactions")
# A status the replicator has not written yet heals when it started this recently (D10).
_STARTING_SECONDS = 120.0
# A match older than this is a ! row before the rollback's questions (G10-05).
VERIFY_STALE_HOURS = 24
# The check --force never accepts: the target is another cluster (§3.2).
NOT_ACCEPTED = ("target_changed",)
# A target the server cannot name (identity "unknown"): what to do before the application writes.
UNSURE_TARGET_ACTION = "check where target.host points before the application writes to it"
REASON_PLACEHOLDER = "<why you roll back>"
RETURN_SECTION = "(runbook, Returning to DSQL after a rollback)"
# The dry run's verdict starts with it (S44); the guides quote it.
DRY_RUN_RECORDED = "dry run recorded"
# Every "finish it" a screen prints names dfr rollback (S4): in a terminal it shows what is left
# and asks to finish it (the steps already done are skipped).
FINISH_NOTE = "finish it in a terminal (it shows what is left, then asks)"
FINISH_PIPED = "finish it without the pipe (it shows what is left, then asks)"
# The questions of a real rollback (G10-05/06, decision 3 of 2026-12-18): the reason, then one
# confirm word, ``rollback`` when the checks pass, ``force`` while a ✗ check fails. The preview's
# header and its database row name the target, Region and account (qw11), not the question.
REASON_QUESTION = "Why do you roll back? (recorded with the rollback)"
ROLLBACK_QUESTION = confirm_question("rollback", "hand the database over")
FORCE_QUESTION = confirm_question("force", "roll back although the ✗ checks fail")
FINISH_QUESTION = confirm_question("rollback", "finish the rollback")
# A reason is asked once more after an empty line (it absorbs a stray Enter after a paste), then
# the rollback is cancelled (G10-07).
REASON_ATTEMPTS = 2
# The differences canonical 4 says are no replication fault: one text and one next:, verify's
# (status and the rollback dry run say them with it). The name stays: other code imports it.
NEVER_WROTE = verify_cmd.NEVER_WROTE
# The steps a screen's next: gives (Check.step): waiting first, one-command fixes next, dfr help last.
WAIT_VERIFIED = (status_cmd.WAIT_LABEL, (dfr("status", "--wait"),))
DECIDE_NEXT = (verify_cmd.DECIDE, (verify_cmd.DECIDE_HELP,))
MISMATCH_NEXT = ("read what to do", (dfr("help", "verify_mismatch"),))
CHECK_AGAIN_NEXT = ("fix it, then check again", (dfr("rollback", "--dry-run"),))
# The next: of a dry run with nothing to fix (G10-02): the real rollback, only on its day.
ROLLBACK_DAY = ("only on a rollback day, once the application stops writing", (dfr("rollback"),))
ROLLBACK_DAY_PIPED = ("only on a rollback day, run it without the pipe", (dfr("rollback"),))
# Every finished rollback's next: (canonical 8): a value, the writer endpoint, not a command.
ENDPOINT_NOTE = "once it is ready, point the application at this writer endpoint"
# The checks shown under one label are listed as one: a remedy shared by several items of a label
# is printed once, under the last of them.
_RECORD_CHECKS = ("holds", "dead letters", "transactions")
# Checks about the target itself: their actions still hold for the application's writes. The
# server's settings are "settings": "global settings" was wider than a label's 14 columns, so
# each item stood alone above its text (the 2026-12-07 output review, finding F23).
_TARGET_CHECKS = ("settings", "sequences", "triggers")
# The remedy of the records a rollback leaves unapplied (holds, dead letters, incomplete
# transactions): printed once, with a command for each kind listed (finding F12, ``_review``).
REVIEW_NOTE = "review them before the application writes"
# The trust report's words for the classifications of what is not replicated (finding F14):
# "infeasible" and "unmapped-new" are the mapping's names, not a reader's.
_NOT_REPLICATED = {"excluded": "excluded", "infeasible": "cannot be replicated", "unmapped-new": "new in DSQL"}


def _be(n: int) -> str:
    return "is" if n == 1 else "are"


def _them(n: int) -> str:
    return "it" if n == 1 else "them"


def _their(n: int) -> str:
    return "its" if n == 1 else "their"


Step = tuple[str, tuple[Command, ...]]


def _add(checks: Checklist, state: Any, label: str, detail: str, action: Optional[str] = None, *,
         short: Optional[str] = None, step: Optional[Step] = None, whole: Sequence[tuple[str, str]] = (),
         **options: Any) -> None:
    """``Checklist.add`` with the screen-only ``short`` row and ``step`` (``Check``; the 2026-12-18
    redesign): ``short`` None keeps the item off the default screen (the log has it), ``""`` says an
    earlier row speaks for it (tables merged into one row). ``whole``: the lists ``detail`` gives
    cut, each with every name, for the full rendering only (``_every``, ``Check.whole``)."""
    checks.add(state, label, detail, action, **options)
    if short is not None or step is not None or whole:
        checks.items[-1] = dataclasses.replace(checks.items[-1], short=short, step=step, whole=tuple(whole))


def _help(code: str) -> Step:
    """``read what to do`` with ``dfr help <code>``: the runbook row of a state no command fixes."""
    return ("read what to do", (dfr("help", code),))


@dataclass(frozen=True)
class CutbackOptions:
    mode: Mode = "rollback"
    force: bool = False
    verify: bool = False
    reason: Optional[str] = None
    chunk_rows: int = integrity.CHUNK_ROWS
    # --yes: --apply asks nothing in a terminal either (for a script that has one), as without a
    # terminal; with --verify alone it changes nothing (--verify asks nothing, 2026-12-18).
    yes: bool = False
    # The --set values the dry run was given, redacted (surface.takes_set: the dry run only): its
    # verdict and its row say so (the review of the safety batch, W13).
    overrides: tuple[str, ...] = ()
    # --wait TIME (D12): rollback alone in a terminal; seconds, None without it.
    wait: Optional[float] = None


@dataclass(frozen=True)
class _Quick:
    """What the quick checks found, as values. ``--apply`` compares the look right before the
    freeze with the first one by these (D95), not by check label: every lag failure is "lag"
    (replication stopped, canary not written, lag too high), and a count accepted with --force can
    grow. ``lag_kind`` is None when the lag check passed, and ``writes`` when the writes check did.
    ``resync``: the newest resync as this look read it (``_resync_state``); None when not read.
    ``purges``: the dead-letter purge record as this look read it (``dlq_purge.read``): a purge
    since the first look lowers the dead-letter count, which reads as better (batch B's D19)."""

    lag_kind: Optional[str]          # not_running | canary_off | no_canary | writer_failed | behind
    holds: int
    dead_letters: int
    incomplete: int
    lag: dict[str, Any] = field(default_factory=dict)
    writes: Optional[str] = None     # not_running | unknown | flowing
    application: dict[str, Any] = field(default_factory=dict)
    resync: Optional[resync_run.ResyncState] = None
    # The labels of the quick checks that failed in a way time alone heals (D10: the writes while
    # the replicator applies them, the lag while replication is on and the canary measured or not
    # in yet), and when the writes check passes if no write arrives (D11); a screen's, never the
    # JSON's.
    heals: frozenset[str] = frozenset()
    pass_at: Optional[datetime] = None
    purges: Mapping[str, Purge] = field(default_factory=dict)

    @property
    def purged_at(self) -> Optional[datetime]:
        """The newest purge's time in the record; None for none."""
        newest = dlq_purge.latest(self.purges)
        return newest.at if newest is not None else None

    def worse_than(self, first: _Quick) -> set[str]:
        """Labels of the checks that fail now in a way the first look did not show: the lag fails
        now and passed then, or replication has stopped since a lag was accepted while it was on
        (DSQL down, then replication stopped: the changes still in Kinesis are never applied), or
        more records wait than were accepted, or a resync started since (``resync_started_since``),
        or pending dead letters were purged since (``purged_since``: the count went down, the
        changes lost). The kinds of a lag while replication is on (canary off, none arrived yet, not
        written, too high) are one class: during a DSQL brownout the canary write fails and succeeds
        by turns, and a lag that grew stays accepted; the trust report shows the lag right before
        the freeze."""
        stopped = self.lag_kind == "not_running" and first.lag_kind != "not_running"
        worse = {"lag"} if self.lag_kind is not None and (first.lag_kind is None or stopped) else set()
        # Application changes seen now where none were, or none could be seen: --force accepted
        # writes it could not measure, not writes that arrive.
        if _WRITES_RANK[self.writes] > _WRITES_RANK[first.writes] or self.wrote_since(first):
            worse.add("writes")
        for label, now, before in (("holds", self.holds, first.holds),
                                   ("dead letters", self.dead_letters, first.dead_letters),
                                   ("transactions", self.incomplete, first.incomplete)):
            if now > before:
                worse.add(label)
        if self.resync_started_since(first):
            worse.add("resync")
        if self.purged_since(first):
            worse.add("purge")
        return worse

    def purged_since(self, first: _Quick) -> bool:
        """A purge of pending dead letters recorded after the first look's newest."""
        now, before = self.purged_at, first.purged_at
        return now is not None and (before is None or now > before)

    def purged_entries_since(self, first: _Quick) -> list[Purge]:
        """The record's entries a purge wrote since the first look, the count each added."""
        found = []
        for key, entry in self.purges.items():
            seen = first.purges.get(key)
            if seen is None or entry.at > seen.at:
                found.append(dataclasses.replace(entry, count=entry.count - (seen.count if seen else 0)))
        return sorted(found, key=lambda p: p.at)

    def resync_started_since(self, first: _Quick) -> bool:
        """A resync began after the first look (a record newer than the one it read: another run
        id, or the interrupted run taken over, which keeps its id and begins again), or the one it
        found not running runs now. Either reloads tables the checks and the trust report saw
        otherwise, and a rollback now can freeze one half-reloaded. --force accepted the resync
        the first look found running, which may still run or have ended since, not another one
        (the CLI benchmark of 2026-12-09, rank 2)."""
        current, seen = self.resync, first.resync
        if current is None or current.run is None:
            return False
        now = current.run
        if seen is None or seen.run is None or now.run_id != seen.run.run_id or now.started_at > seen.run.started_at:
            return True
        return current.running and not seen.running

    def wrote_since(self, first: _Quick) -> bool:
        """The first look found the writes stopped, and the replicator has applied a change newer
        than any it saw: the application wrote in between, though each look may pass on its own."""
        if first.writes is not None:
            return False
        now, before = self.application.get("last_change_at"), first.application.get("last_change_at")
        return now is not None and (before is None or datetime.fromisoformat(now) > datetime.fromisoformat(before))


# How much a writes check says is wrong (replication down: nothing, the lag check fails for it).
_WRITES_RANK: dict[Optional[str], int] = {None: 0, "not_running": 0, "unknown": 1, "flowing": 2}


@dataclass
class _Findings:
    """Everything the checks found; the JSON report and the text are both made from it."""

    checks: Checklist = field(default_factory=Checklist)
    quick: Optional[_Quick] = None
    changed: list[Check] = field(default_factory=list)      # quick checks worse right before the freeze
    lag: dict[str, Any] = field(default_factory=dict)
    writes: dict[str, Any] = field(default_factory=dict)       # the writes check's look (_application)
    orphans: list[integrity.OrphanScan] = field(default_factory=list)
    generators: list[sequences.Generator] = field(default_factory=list)
    trigger_checks: list[integrity.TriggerCheck] = field(default_factory=list)
    trust: dict[str, Any] = field(default_factory=dict)
    verify: Optional[dict[str, Any]] = None
    actions: list[dict[str, Any]] = field(default_factory=list)
    states: dict[str, TableTrust] = field(default_factory=dict)  # each replicated table's trust state (D44)
    unproven: frozenset[str] = frozenset()                       # the tables _check_verified failed (G10-01)
    resync: Optional[resync_run.ResyncState] = None
    identity: Optional[dict[str, Any]] = None
    applied: Optional[cutback_log.Entry] = None                  # the newest apply row, on a frozen target
    restore_triggers: bool = True                                # rollback.restore_triggers
    # The plan's "will be re-created as <account>" look, and the account: once --apply re-created
    # them it says so in the past, with a remedy that still holds (finding F5).
    definer_check: Optional[Check] = None
    account: Optional[str] = None
    # The target as the plan and the questions name it (admin_meta.named_target, qw11).
    target: str = "the target"
    # Its pieces, for the preview's header and rows (G10-05): the RDS id (or the host when it has
    # no RDS name), its Region (None then) and the account (the stream's: admin_meta.named_target).
    host_label: str = "the target"
    region: Optional[str] = None
    aws_account: Optional[str] = None
    # The rollback account (CURRENT_USER() on MySQL, read when triggers come back) and the saved
    # triggers whose definer is another account: the plan says "unchanged" or "becomes" (G10-09).
    me: Optional[str] = None
    other_definers: frozenset[str] = frozenset()
    # A database dfr did not make (target.existing, or its mode record: NC-63, NC-68): its
    # triggers come back as their definers, its sequences and triggers wait for their locks, and
    # its texts name it, never the clone.
    existing: Optional[str] = None
    # The commands in progress a dry run found (status's ``in_progress``, D8; batch B's review,
    # B-C2): its info items and the document's optional ``in_progress``. The forms that take the
    # lock have been refused by one of them already, or show a resync in its own check.
    in_progress: list[dict[str, Any]] = field(default_factory=list)

    @property
    def not_accepted(self) -> list[Check]:
        """Failed checks --force does not accept."""
        return [c for c in self.checks.failures if c.code in NOT_ACCEPTED]


def _now() -> datetime:
    """The clock of the checks and the screens, as ``resync_run._now``: a match of another UTC day
    than this one carries its date (``_moment``). A test sets it to the moment of its records:
    made before 00:00 UTC and printed after, they were dated where the test expected none (two
    tests failed so in the full run of 2026-12-07 and passed alone)."""
    return datetime.now(timezone.utc)


def run_cutback(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO,
                options: CutbackOptions = CutbackOptions(), as_json: bool = False, color: bool = False,
                clock: Callable[[], float] = time.monotonic, verbose: bool = False,
                stdin: TextIO = sys.stdin, gate: Gate = GO, err: Optional[TextIO] = None,
                sleep: Callable[[float], None] = time.sleep) -> int:
    """``gate``: kept for the callers; nothing asks through it (``--verify`` asks nothing since the
    2026-12-18 decisions, the terminal's flow asks its own words, D36; the dry run asks nothing,
    S44).

    ``--apply`` in a terminal (not ``--yes``, not ``--json``) shows the screen of rollback alone
    and asks only the word ``rollback``: its flags answer the other questions (``_ask``'s
    ``flags``). It froze replication without a screen before (the 2026-12-09 CLI benchmark, rank
    9, which reopens D36/S38's "the flag is its own confirmation"). With ``--json`` at a terminal,
    or with its output piped, it is refused before the checks (exit 2, ``_apply_piped``): neither
    can ask. Without a terminal, or with ``--yes``, it rolls back at once, as before.

    While the checks run, a terminal's ``err`` (default stderr) shows one live line, erased
    before the screen (STYLE rule 7): nothing showed any life until every check was done, for
    minutes in an incident (the 2026-12-07 output review, finding F6). Never with ``--json``.

    ``--apply --reason`` with the placeholder of a printed command still in it is refused before
    anything is read: it was recorded as the reason (finding F3).

    The forms that may freeze (D5: the terminal's flow, ``--apply``, the finish) take the rollback
    lock and write its row before the checks (``_hold``), and give them back however they end.
    ``sleep``: ``--wait``'s pause between its looks (a test gives its own)."""
    if options.mode == "apply":
        refuse_placeholder(options.reason, REASON_PLACEHOLDER, "rollback --apply")
    stream = sys.stderr if err is None else err
    # Its own clock: ``clock`` times the checks for the verdict, and a test counts its looks.
    live = LiveLine(stream, enabled=not as_json and is_terminal(stream), color=color)
    started = clock()
    try:
        db = services.open_target(cfg, admin=True)
    except ReplicatorError as exc:
        # Never refused before the open (S15: a rollback is not stopped by a file test); a failed
        # open before the clone says so, rather than a secret this host cannot read yet.
        # After a teardown there is nothing left to roll back to: what dfr alone says of it.
        missing = host_state.taken_down(cfg, exc, config_label, aws=getattr(services, "aws", None),
                                        state_dir=getattr(services, "state_dir", None)
                                        ) or host_state.explained(exc, cfg, config_label)
        if missing is None:
            raise
        raise missing from exc
    try:
        schema.require_current(db)
        state = lease.read_state(db)
        db.rollback()
        frozen = state.frozen_at is not None
        applied: Optional[cutback_log.Entry] = None
        if frozen:
            applied = cutback_log.last(db, cutback_log.APPLY, finished=False)
            db.rollback()
            if options.mode == "apply" and applied is not None and applied.finished_at is not None:
                return _already(cfg, options, state, applied, config_label, out, as_json, color)
        # rollback alone: the terminal's flow; --apply: the same screen and only the word, unless
        # --yes (--yes with rollback --verify alone changes nothing: --verify asks nothing).
        asks = options.mode == "rollback" or options.mode == "apply" and not options.yes
        terminal = asks and not as_json and prompt.interactive(stdin, out)
        # A terminal whose output is a pipe (dfr rollback | tee): the dry run says why, and names
        # dfr rollback without the pipe (D35 keeps asking only with both; the benchmark review of
        # 2026-12-09, rank 10).
        piped = options.mode == "rollback" and not as_json and not terminal and prompt.piped(stdin, out)
        person = prompt.interactive(stdin, out) or prompt.piped(stdin, out)     # stdin a terminal
        if asks and options.mode == "apply" and not terminal and person:
            # --apply typed at a terminal that cannot ask it: its output in a pipe (dfr rollback
            # --apply ... | tee rollback.log; A-S4 of batch A's review), or --json, whose document
            # asks nothing (re-test batch 1, P-26). Either froze replication at once, with no screen
            # and no word. Refused before the checks, naming why (exit 2).
            return _apply_piped(options, config_label, out, color, as_json=as_json)
        if options.mode == "rollback" and not terminal:     # no terminal, or --json: the dry run
            options = dataclasses.replace(options, mode="dry-run")
        # D5: every form that may freeze holds the lock; a dry run reads only.
        holder = _hold(db) if terminal or options.mode == "apply" else _NO_HOLDER
        try:
            return _checked(cfg, db, services, options, state, applied, frozen, terminal, piped, holder,
                            config_label=config_label, out=out, as_json=as_json, color=color, clock=clock,
                            verbose=verbose, stdin=stdin, live=live, started=started, sleep=sleep)
        finally:
            holder.end()
    finally:
        db.close()


def _checked(cfg: ReplicatorConfig, db: TargetDb, services: Services, options: CutbackOptions,
             state: lease.LeaseState, applied: Optional[cutback_log.Entry], frozen: bool,
             terminal: bool, piped: bool, holder: Any, *, config_label: str, out: TextIO, as_json: bool, color: bool,
             clock: Callable[[], float], verbose: bool, stdin: TextIO, live: LiveLine, started: float,
             sleep: Callable[[float], None]) -> int:
    """``run_cutback`` from the checks on, the lock held (``holder``) for D5's forms. ``--verify``
    asks nothing, in a terminal or without one (decision 2 of 2026-12-18, and the applied default
    that a command that no longer asks just runs without a terminal): it compares as one of the
    checks (``_check_replication``)."""
    with live:
        report, catalogs, found = _look(cfg, db, services, options, state, config_label, live=live)
    found.applied = applied
    if options.mode == "apply" and not terminal:
        return _apply(cfg, db, services, catalogs, found, options, state, report, config_label, out, as_json,
                      color, started, clock, verbose, live=live, holder=holder)
    if terminal and frozen:
        return _finish(cfg, db, services, options, state, report, catalogs, found, config_label, out, stdin,
                       color, started, clock, verbose, live=live, holder=holder)
    if terminal:
        return _ask(cfg, db, services, options, state, report, catalogs, found, config_label, out, stdin,
                    color, started, clock, verbose, live=live, flags=options.mode == "apply", holder=holder,
                    sleep=sleep)
    document = _document(cfg, options, report, found, state, config_label, clock() - started)
    if frozen:
        # Nothing left to rehearse: what is left, and nothing recorded.
        document["recorded"] = False
        screen = _frozen_screen(found, document, config_label, verbose=verbose, dry_run=True, piped=piped)
        return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=verbose,
                     text=lambda paint: _frozen_text(found, document, config_label, dry_run=True, piped=piped,
                                                     color=paint))
    # The rehearsal's audit row, whatever the verdict (S44): the only write a dry run makes.
    document["recorded"] = True
    _on_apply(document, document["checks"], mark="state")
    cutback_log.record(db, cutback_log.DRY_RUN, document)
    screen = _dry_run_screen(found, document, config_label, verbose=verbose, piped=piped)
    return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=verbose,
                 text=lambda paint: _dry_run_text(found, document, config_label, piped=piped, color=paint))


class _NoHolder:
    """The dry run's holder: it takes no lock and writes no row (D5)."""

    def phase(self, text: str) -> None:
        pass

    def end(self) -> None:
        pass


_NO_HOLDER = _NoHolder()


def _hold(db: TargetDb) -> operation.Holder:
    """The rollback lock and its row (D4, D5), before the checks: another rollback in progress, or
    a teardown, refuses it (exit 1, nothing changed, the holder named); it never waits. The
    activity log gets the ``started`` line (rank 2 (3)): a rollback can wait at its questions for
    a long while."""
    holder = operation.begin(db, "rollback", command=activity.command_text(activity.words), by=activity.who(),
                             phase="at its checks")
    if holder is None:
        other = operation.held_by(db, "rollback") or operation.InProgress("rollback", written=False)
        raise operation.refusal("rollback", other, why=operation.own_lock_why(other))
    try:
        teardown = operation.held_by(db, "teardown")
        if teardown is not None:
            raise operation.refusal("rollback", teardown, why=operation.WHY[("rollback", "teardown")])
    except BaseException:
        # Refused, or a Ctrl-C or a hangup while it reads: the row goes too, not the lock alone
        # with the connection (as admin_tables._hold).
        holder.end()
        raise
    activity.started()
    return holder


# --apply typed at a terminal whose output is a pipe: refused, naming the pipe (A-S4 of batch A's
# review). The pipe's words are the previews' (prompt.PIPED, prompt.UNPIPED_NOTE).
APPLY_PIPED = f"rollback refused: {prompt.PIPED}, and --apply asks before it freezes replication; nothing changed"
APPLY_PIPED_NOTE = f"{prompt.UNPIPED_NOTE} (it shows the checks, then asks the word rollback)"
APPLY_SCRIPT_NOTE = "or roll back without a question, for a script, confirmed"
# --apply --json typed at a terminal: refused as the pipe is, since a document cannot ask (re-test
# batch 1, P-26). Plain literals, as the docs quote them.
APPLY_JSON = "rollback refused: --json cannot ask, and --apply asks before it freezes replication; nothing changed"
APPLY_JSON_NOTE = "run it without --json to be asked (it shows the checks, then asks the word rollback)"
APPLY_JSON_RECORD = "refused: --json cannot ask"         # its activity note


def _apply_piped(options: CutbackOptions, config_label: str, out: TextIO, color: bool, *,
                 as_json: bool = False) -> int:
    """``rollback --apply`` (no ``--yes``) with standard input a terminal and its output a pipe or
    a file (``| tee rollback.log``), or with ``--json``, which cannot ask: a person at a terminal,
    who would have frozen replication at once, with no screen and no word, since ``--apply`` asks
    only when both are terminals (D35) and never in a document. Refused before anything is checked
    or recorded, exit 2: run it without the pipe (or ``--json``) to be asked, or with ``--yes`` (a
    script), as every write's pipe preview says (STYLE rule 19). With ``--json`` (the pipe too) the
    same report as a document, in its words, and the script's line ``--yes --json``. Nothing is
    read: the checks take minutes in an incident, and the run that asks does them."""
    report = Report(command="rollback", config=config_label, checks=[], verdict=APPLY_JSON if as_json else APPLY_PIPED,
                    exit_code=ExitCode.CONFIG_ERROR, next_note=APPLY_JSON_NOTE if as_json else APPLY_PIPED_NOTE,
                    next=(_typed_command(options),), alternative_note=APPLY_SCRIPT_NOTE,
                    alternative=(dataclasses.replace(_typed_command(options, "--yes", *(["--json"] if as_json else [])),
                                                     confirmed=True),),
                    verbose_option=False, json_option=False)
    if as_json:
        out.write(json.dumps(render_json(report), indent=2, default=str) + "\n")
    else:
        def build(paint: bool) -> _Text:
            first = state_line("refused", [f"--apply asks before it freezes replication, and {prompt.PIPED}",
                                           "--apply asks first, and stdout is a pipe"], color=paint)
            following = next_block("run it without the pipe to be asked", _typed_command(options), color=paint)
            screen = skeleton(first, (), following)
            full = render_text(report, verbose=True, color=paint, more=False).split("\n")
            return _Text(screen, "\n".join([first, *full[1:]]))

        _emit(out, build, verbose=False, color=color)
    # With --json, the verdict's own words: nothing was previewed, and its output may well be a
    # terminal (the review of re-test batch 1, UX-6).
    activity.note(APPLY_JSON_RECORD if as_json else "previewed (no terminal)")
    return int(ExitCode.CONFIG_ERROR)


def _typed_command(options: CutbackOptions, *more: str) -> Command:
    """The rollback as it was typed (its mode and options), with ``more`` after them."""
    words = ["rollback"]
    if options.mode == "dry-run":
        words.append("--dry-run")
    elif options.mode == "apply":
        words += ["--apply", *(["--force"] if options.force else []), "--reason", options.reason or REASON_PLACEHOLDER]
    if options.verify:
        words.append("--verify")
    if options.chunk_rows != integrity.CHUNK_ROWS:
        words += ["--chunk-rows", str(options.chunk_rows)]
    return dfr(*words, *more)


def _say(live: Optional[LiveLine], what: str) -> None:
    """What the checks do now, on the live line (finding F6, G10-04), with `` · safe to Ctrl-C``:
    they only read, and a Ctrl-C there gives the lock back; nothing without one."""
    if live is not None:
        live.say(what, safe=True)


def _look(cfg: ReplicatorConfig, db: TargetDb, services: Services, options: CutbackOptions,
          state: lease.LeaseState, config_label: str, *,
          live: Optional[LiveLine] = None) -> tuple[Any, CatalogState, _Findings]:
    """Every check, the plan and the trust report: what a dry run shows and --apply decides on.
    ``live``: the terminal's live line, which says each phase (finding F6)."""
    frozen = state.frozen_at is not None
    now = _now()
    _say(live, "checking replication")
    report = status_cmd.collect(cfg, db, config_label=config_label, now=now,
                                **status_cmd.sentinel_inputs(services, cfg))
    # A table that cannot be replicated is a failed check here (exit 1), not the replicator's stop:
    # on a frozen target the remaining steps leave it out, and dfr start would refuse there.
    catalogs = load_catalogs(cfg, db, check_triggers=False, check_infeasible=False)
    found = _Findings(restore_triggers=cfg.rollback.restore_triggers, target=named_target(cfg),
                      host_label=cfg.target.host_label if cfg.target.rds_region else cfg.target.host,
                      region=cfg.target.rds_region, aws_account=cfg.source.account_id)
    found.existing = init_record.effective_existing(cfg, db)
    found.resync = _resync_state(db, now)
    found.states = _trust_states(db, catalogs, found.resync)
    if frozen:
        at = when(state.frozen_at, now, ago=False)  # type: ignore[arg-type]
        found.checks.add("info", "replication", f"frozen at {at} by {freeze_owner(state.frozen_by)}; only the "
                         "remaining steps are checked")
    else:
        _check_replication(cfg, db, services, report, catalogs, found, options, live=live)
        if options.verify:
            # --verify has just compared every table: the trust report reads its matches.
            found.states = _trust_states(db, catalogs, found.resync)
    if options.mode == "dry-run":
        _in_progress(found, report.doc, now)
    _say(live, "reading the sequences and triggers")
    _plan(cfg, db, catalogs, found, gate=not frozen)
    found.trust = _trust(cfg, db, report, catalogs, found)
    return report, catalogs, found


def _foreign_keys(catalogs: CatalogState) -> int:
    """How many foreign keys the orphan scan reads: those of every replicated target table."""
    tables = (catalogs.target.tables.get(m.target_key) for m in catalogs.mappings.tables.values() if m.replicable)
    return sum(len(t.foreign_keys) for t in tables if t is not None)


# --------------------------------------------------------------------------- checks


def _in_progress(found: _Findings, doc: Mapping[str, Any], now: datetime) -> None:
    """The dry run's look at the commands in progress (batch B's review, B-C2): an info item for
    each that dfr and status show, with its words (``in progress  dfr rollback by alice since
    14:31 UTC, at its questions; a rollback, resync or teardown is refused until it ends``) and the
    refusal's way out with ``dfr status`` (``operation.way_out``), so it shows without --verbose;
    one left over, with --verbose (``left over  …``); and the document's ``in_progress``, as
    status's. A rehearsal takes no lock, so nothing refuses it: it says what a rollback now would
    meet. A running resync is the resync check's, as status leaves it to its Resync row."""
    found.in_progress = [entry for entry in doc.get("in_progress") or () if isinstance(entry, dict)]
    shown = {text for _, _, text in status_cmd.in_progress_items(doc, now)}
    for entry in operation.entries(found.in_progress):
        if entry.stale and entry.text(now) in shown:
            found.checks.add("info", "left over", entry.text(now), verbose=True)
        elif not entry.stale and entry.text(now, refusing=True) in shown:
            _add(found.checks, "info", "in progress", entry.text(now, refusing=True), operation.way_out(entry),
                 commands=(dfr("status"),), short=f"{entry.who()} is in progress, so a rollback now is refused",
                 step=("see where it stands", (dfr("status"),)))


def _check_replication(cfg: ReplicatorConfig, db: TargetDb, services: Services, report: Any,
                       catalogs: CatalogState, found: _Findings, options: CutbackOptions, *,
                       live: Optional[LiveLine] = None) -> None:
    checks = found.checks
    # existing only when set: a clone-mode call is the one before batch F.
    found.identity = _check_identity(cfg, db, checks, **({"existing": found.existing} if found.existing else {}))
    found.quick = _quick_checks(cfg, db, report, checks, dry_run=options.mode == "dry-run", resync=found.resync,
                                states=found.states, again=_again(options))
    found.lag = found.quick.lag
    found.writes = found.quick.application
    _check_resync(found.resync, checks)

    mappings = catalogs.mappings
    new = sorted(k for k, m in mappings.tables.items() if m.classification is Classification.UNMAPPED_NEW)
    if new:
        n = len(new)
        every = _every(new)
        _add(checks, "fail", "tables", f"{count(n, 'DSQL table')} {_be(n)} not replicated; {_their(n)} data stays in "
             "DSQL: " + every.cut, f"create {_them(n)} on the target, then copy {_them(n)} from DSQL; or "
             "accept the loss with --force", commands=(dfr("admin", "mapping", "refresh"),
                                                       dfr("admin", "resync", "--tables", ",".join(new))),
             short=f"{count(n, 'DSQL table')} {_be(n)} not replicated: {_their(n)} data stays in DSQL",
             step=_help("unmapped_new"), whole=(every,))
    dropped = columns_not_replicated(mappings)
    if dropped:
        every = _every([f"{t}: {', '.join(c)}" for t, c in dropped.items()], sep="; ")
        n = sum(len(v) for v in dropped.values())
        _add(checks, "fail", "columns", f"{count(n, 'DSQL column')} {'has' if n == 1 else 'have'} no target column; "
                   f"{_their(n)} {'value stays' if n == 1 else 'values stay'} in DSQL: " + every.cut,
                   f"add {_them(n)} to the target and copy the {'table' if len(dropped) == 1 else 'tables'} again, "
                   f"or leave {_them(n)} out on purpose, then check again; or accept the loss with --force",
                   commands=(*(config_set(*(f"mapping.exclude_columns.{t}+={c}" for c in columns))
                               for t, columns in dropped.items()), dfr("rollback")),
             short=f"{count(n, 'DSQL column')} {'has' if n == 1 else 'have'} no target column: "
                   f"{_their(n)} {'value stays' if n == 1 else 'values stay'} in DSQL",
             step=_help("columns_not_replicated"), whole=(every,))
    # Infeasible tables are left in the mapping only under mapping.on_infeasible: fail (load_catalogs).
    infeasible = [m for _, m in sorted(mappings.tables.items()) if m.classification is Classification.INFEASIBLE]
    if infeasible:
        n = len(infeasible)
        every = _every([m.source_key + (f" ({'; '.join(m.reasons)})" if m.reasons else "") for m in infeasible],
                        sep="; ")
        _add(checks, "fail", "tables", f"{count(n, 'table')} cannot be replicated (mapping.on_infeasible: fail): the "
                   f"replicator stops on {_them(n)}, and {_their(n)} changes stay in DSQL: " + every.cut,
                   f"leave {_them(n)} out, start replication and check again (or fix the target "
                   f"{'table' if n == 1 else 'tables'} first); or accept the loss with --force",
                   commands=(dfr("init", "--exclude-unsupported-tables"), dfr("start"), dfr("rollback")),
             short=f"{count(n, 'table')} cannot be replicated: {_their(n)} changes stay in DSQL",
             step=_help("infeasible"), whole=(every,))
    skipped = sorted(k for k, m in mappings.tables.items() if m.classification is Classification.EXCLUDED)
    if skipped:
        # Left out on purpose: a note, never a look (H28). A cut list ends with its count.
        checks.add("info", "tables", f"{count(len(skipped), 'table')} {_be(len(skipped))} excluded from "
                   "replication: " + _cut(skipped, 5), "to list every table", commands=(tables_command(every=True),),
                   verbose=True)

    keys = _foreign_keys(catalogs) if live is not None and live.enabled else 0
    if keys:
        _say(live, f"checking {count(keys, 'foreign key')} for orphan rows")
    found.orphans = integrity.scan_orphans(db, mappings, catalogs.target, catalogs.dsql,
                                           chunk_rows=options.chunk_rows)
    if any(s.source_enforced is False and s.samples for s in found.orphans):
        _say(live, "looking the orphan rows up in DSQL")
        dsql = _open_dsql(cfg, services, checks)
        if dsql is not None:
            try:
                integrity.confirm_in_dsql(dsql, found.orphans, mappings, catalogs.dsql, cfg.target.engine)
            finally:
                dsql.close()
    _vouch_by_verification(db, found.orphans, mappings, cutover_at=cfg.baseline.cutover_at,
                           now=_now(), listed=_listed_unsearched(report)[0])
    _report_orphans(found.orphans, checks)

    problems = list(integrity.global_settings(db))
    for number, problem in enumerate(problems):
        short = (problem if len(problems) == 1 and cells(problem) <= WIDTH - 4 else
                 f"{count(len(problems), 'server setting')} need{'s' if len(problems) == 1 else ''} a fix before "
                 "the application writes" if number == 0 else "")
        _add(checks, "fail", "settings", problem,
             f"fix {'this setting' if len(problems) == 1 else 'these settings'} before the application writes",
             short=short, step=CHECK_AGAIN_NEXT)

    if options.verify:
        _comparing(cfg, db, mappings, live)
        try:
            found.verify = _verify(cfg, services, checks)
        finally:
            if live is not None:
                live.form = None
    else:
        found.unproven = _check_verified(db, mappings, checks, report, states=found.states)


COMPARING = "comparing every table with DSQL"


def _comparing(cfg: ReplicatorConfig, db: TargetDb, mappings: Any, live: Optional[LiveLine]) -> None:
    """rollback --verify's live line (G10-04): ``comparing every table with DSQL, 2m 10s of about
    6m · safe to Ctrl-C`` when the target's statistics give an estimate of a minute or more (the
    time the compare's own, ``of about`` as verify's live line rounds it and gone once the time
    passes it); else ``comparing every table with DSQL, <elapsed>``. The statistics are read only
    for a terminal's line."""
    if live is None or not live.enabled:
        _say(live, COMPARING)
        return
    tables = [m for _, m in sorted(mappings.tables.items()) if m.replicable]
    found = verify_cmd.estimate(db, tables, rate=cfg.verify.source_rps, chunk_rows=cfg.verify.chunk_rows, extra=True)
    db.rollback()
    if found is None or found[1] < 60:
        _say(live, COMPARING)
        return
    about, said = verify_cmd._shown_total(found[1])
    began = live.ticks()

    def form() -> tuple[str, ...]:
        seconds = live.ticks() - began
        took = format_duration(seconds)
        if seconds > said:
            return (f"{COMPARING}, {took}", f"comparing every table, {took}")
        return (f"{COMPARING}, {took} of about {about}", f"comparing every table, {took} of about {about}",
                f"{COMPARING}, {took}")

    live.form = form
    live.say(COMPARING, safe=True)


def _cut(items: Sequence[str], limit: int) -> str:
    """Up to ``limit`` items, then how many more (``a, b … 12 more``): the command next to it lists them."""
    return and_more(list(items), limit)


class _Every(NamedTuple):
    """A list of names as an item's text gives it (``cut``: what --json has always said, up to five
    names, then how many more) and as the full rendering gives it (``whole``: every name). A
    ``(cut, whole)`` pair: ``Check.whole`` and ``Fact.whole`` take it as it is."""

    cut: str
    whole: str


def _every(items: Sequence[str], sep: str = ", ", *, counted: bool = True) -> _Every:
    """Every one of ``items`` for the full rendering (the record, --verbose), which exists to hold
    everything: an item's list names each table there, wrapped at the row's text column (the
    2026-12-20 retest: ``… 1 more`` there named five of six). The item's text, which --json gives,
    keeps the cut list it always had (conventions §7 and §8: --json is unchanged): five names and
    ``… N more`` (``and_more``), or (``counted`` False) the first five alone, as those lists were.
    The short screen's row counts them instead. ``_cut`` stays for a list a command next to it
    lists (the excluded tables)."""
    items = list(items)
    cut = and_more(items, 5, sep=sep) if counted else sep.join(items[:5])
    return _Every(cut, sep.join(items))


def _check_identity(cfg: ReplicatorConfig, db: TargetDb, checks: Checklist, *,
                    existing: Optional[str] = None) -> dict[str, Any]:
    """Whether the target is the cluster the first init recorded (§3.2): another one refuses even
    with --force (exit 2). One the server cannot say is a failed check that --force accepts: the
    check is there to stop a rollback into the wrong database, so a person decides. ``existing``:
    a database dfr did not make, which the texts name (NC-68)."""
    record = identity.load(db)
    db.rollback()
    server = identity.read_server(db)
    found = identity.compare(record, server, host=cfg.target.host, port=cfg.target.effective_port,
                             database=cfg.target.database)
    show = (config_show("target.host"),)
    if found.state == "other":
        _add(checks, "fail", "target", found.text, (f"the replicator writes only to {existing} (target.existing)"
                                                    if existing else "the replicator writes only to the clone")
             + "; see what target.host says", commands=show, code=found.code,
             short=f"target.host is {found.text.split(':', 1)[0]}",
             step=(_point_step(existing, "check again"), (dfr("rollback", "--dry-run"),)))
    elif found.state == "unknown":
        _add(checks, "fail", "target", found.text, UNSURE_TARGET_ACTION + f"; if it is {existing or 'the clone'}, "
             "accept it with --force", commands=show, code=found.code,
             short="cannot tell whether target.host is the cluster the first init recorded",
             step=("see where target.host points", show))
    elif found.state == "same":
        checks.add("ok", "target", found.text)
    else:
        checks.add("info", "target", found.text, verbose=True)
    return {"state": found.state, "code": found.code, "text": found.text}


def _resync_unit_active() -> Optional[bool]:
    """Whether the background resync's unit is active; None where systemd cannot say."""
    unit = systemd.read_unit(systemd.RESYNC_UNIT)
    if unit is None:
        return None
    if unit.load == "not-found":
        return False
    return unit.active in ("active", "activating", "reloading")


def _resync_state(db: TargetDb, now: datetime) -> resync_run.ResyncState:
    """The newest resync: running, done, or interrupted (its rows not done). systemd is asked only
    when a resync that has not ended ran in a unit of its own."""
    run = resync_run.current(db)
    asked = _resync_unit_active() if run is not None and run.unit and run.finished_at is None else None
    found = resync_run.state(db, now=now, unit_active=asked)
    db.rollback()
    return found


def _trust_states(db: TargetDb, catalogs: CatalogState,
                  resync: Optional[resync_run.ResyncState]) -> dict[str, TableTrust]:
    tables = sorted(k for k, m in catalogs.mappings.tables.items() if m.replicable)
    reset = init_record.reset_at(db)
    states = trust.table_states(db, tables, reset_at=reset, resync=resync)
    db.rollback()
    return states


def _rows(n: Optional[int]) -> str:
    if n is None:
        return "?"
    return f"{n / 1_000_000:.1f} M" if n >= 1_000_000 else f"{n:,}"


def _row_count(n: Optional[int]) -> str:
    """``1 row``, ``2 rows``, ``1.2 M rows``, ``? rows`` (``output.count``; the review of
    2026-12-08: "1 rows")."""
    return count(n if n is not None else 0, "row", number=_rows(n))


def _rows_copied(n: Optional[int]) -> str:
    """``1 row copied``, ``1.2 M rows copied`` (the review of 2026-12-08: "1 rows")."""
    return f"{_row_count(n)} copied"


def _check_resync(resync: Optional[resync_run.ResyncState], checks: Checklist) -> None:
    """A resync that runs, or one left unfinished, holds tables half-reloaded: a rollback now would
    freeze them so (A3). --force accepts it, not a resync started after it (``_resync_since``)."""
    if resync is None:
        return
    if resync.running and resync.run is not None:
        run = resync.run
        current = resync.current
        if current is not None:
            estimate = run.estimates.get(current.table_key)
            # "(upsert phase, 1 row)", "(…, 1.2 M of about 4.0 M rows)": never "1 rows" (V6d).
            reloaded = (f"{_rows(current.rows_upserted)} of about {_row_count(estimate)}" if estimate
                        else _row_count(current.rows_upserted))
            what = f"a resync is reloading {current.table_key} ({current.phase} phase, {reloaded})"
        else:
            what = (f"a resync is running ({len(resync.done)} of {count(len(run.tables), 'table')} "
                    f"done)")
        _add(checks, "fail", "resync", f"{what}: a rollback now freezes a half-reloaded table",
             "wait for it to end, or accept it with --force", commands=(RESYNC_WAIT,),
             short="a resync is running: a rollback now freezes a half-reloaded table",
             step=("wait until the resync ends", (RESYNC_WAIT,)))
    if resync.unfinished:
        tables = [p.table_key for p in resync.unfinished]
        first = resync.unfinished[0]
        detail = (f"an interrupted resync left {count(len(tables), 'table')} half-reloaded: {first.table_key} "
                  f"({first.phase} phase since {_moment(first.updated_at)}, {_rows_copied(first.rows_upserted)})")
        if len(tables) > 1:
            detail += ", " + _cut(tables[1:], 4)
        again = dfr("admin", "resync", "--tables", ",".join(tables))
        _add(checks, "fail", "resync", detail, "run it again (it resumes when that is still correct), or accept it "
             "with --force", commands=(again,),
             short=f"an interrupted resync left {count(len(tables), 'table')} half-reloaded",
             step=("run it again (it resumes)", (again,)))


UNSEARCHABLE_ACTION = ("the target key does not map back to one DSQL key (runbook, Verification): make it map back "
                       "and verify again, or look for target rows DSQL lacks by hand and accept with --force")


def _listed_unsearched(report: Any) -> tuple[dict[str, str], int]:
    """Continuous verify's tables it cannot search for target rows DSQL lacks, with why, and how
    many there are: the status document names 20 at most."""
    block = report.doc.get("verify") or {}
    listed = dict(block.get("extra_rows_not_checked") or {})
    return listed, int(block.get("extra_rows_not_checked_count") or len(listed))


def _verify_tables(tables: Sequence[str]) -> Command:
    return dfr("verify", "--tables", ",".join(tables))


def _verifying(report: Any) -> bool:
    """Whether continuous verification runs now (the keys status reads for its next:): replication
    on, verification not turned off (the replicator's document, else the configuration), its
    process not down."""
    doc = getattr(report, "doc", None) or {}
    if not (doc.get("process") or {}).get("alive"):
        return False
    block = doc.get("verify") or {}
    enabled = block.get("enabled")
    if (getattr(report, "verify_enabled", True) if enabled is None else enabled) is False:
        return False
    child = block.get("process") or {}
    return not (child and not child.get("alive"))


def _written(entry: Optional[verify_log.Entry]) -> Optional[int]:
    """The differences on rows replication wrote in a table's recorded mismatch
    (``verify_log.WRITTEN_DIFFERENCES``, what ``TableReport.detail`` keeps); None when the record
    does not say (it was recorded before the count was kept)."""
    return entry.written_differences if entry is not None else None


def _origin_known(db: TargetDb, target_keys: Sequence[str]) -> set[str]:
    """The target tables for which "replication never wrote these rows" can be known (verify's
    ``_never_wrote``): the watermarks are complete (the first init within
    ``verify_cmd.WATERMARK_HORIZON``) and nothing of the table is pending (no dead letter, no
    hold: either leaves no watermark). Nothing when the target cannot say."""
    from .verify_cmd import WATERMARK_HORIZON

    try:
        d = db.dialect
        row = db.fetchone(f"SELECT installed_at FROM {d.meta('meta_version')} WHERE id = 1")
        installed = row[0] if row else None
        if not isinstance(installed, datetime):
            db.rollback()
            return set()
        installed = installed if installed.tzinfo else installed.replace(tzinfo=timezone.utc)
        if _now() - installed >= WATERMARK_HORIZON:
            db.rollback()
            return set()
        known = set()
        for key in target_keys:
            letters = db.fetchone(f"SELECT count(*) FROM {d.meta('dlq')} WHERE status = 'pending' AND "
                                  "table_key = %s", (key,))
            held = db.fetchone(f"SELECT count(*) FROM {d.meta('hold')} WHERE table_key = %s", (key,))
            if not (letters and int(letters[0])) and not (held and int(held[0])):
                known.add(key)
        db.rollback()
        return known
    except Exception:  # noqa: BLE001 - nothing is claimed when the target cannot say
        return set()


def _differing_rows(db: TargetDb, mappings: Any, entries: Mapping[str, verify_log.Entry],
                    differing: Sequence[str]) -> tuple[Optional[str], Optional[Step]]:
    """The rows of the tables that differ (G10-01b, canonical 4), one per line of the text: the
    tables whose recorded mismatch counts rows replication wrote first (``…, including rows
    replication wrote``, read what to do), then the others: ``N tables differ from DSQL, only in
    rows replication never wrote`` when that can be known of each, with the decision as the step;
    the plain ``N tables differ from DSQL`` when a record does not say (recorded before the count
    was kept) or it cannot be known. One table is named in each form, when its row fits."""
    if not differing:
        return None, None

    def differ(keys: Sequence[str], tail: str = "") -> str:
        named = f"{keys[0]} differs from DSQL{tail}"
        if len(keys) == 1 and cells(named) <= WIDTH - 4:
            return named
        return f"{count(len(keys), 'table')} {'differs' if len(keys) == 1 else 'differ'} from DSQL{tail}"

    written = {k: _written(entries.get(k)) for k in differing}
    wrote = [k for k in differing if written[k]]
    rest = [k for k in differing if not written[k]]
    rows = [differ(wrote, ", including rows replication wrote")] if wrote else []
    step = MISMATCH_NEXT if wrote else DECIDE_NEXT
    if rest:
        targets = {k: (mappings.tables[k].target_key if k in mappings.tables else k) or k for k in rest}
        known = (_origin_known(db, sorted(set(targets.values())))
                 if all(written[k] == 0 for k in rest) else set())
        if all(targets[k] in known for k in rest):
            rows.append(differ(rest, f", {NEVER_WROTE}"))
        else:
            rows.append(differ(rest))
            step = MISMATCH_NEXT
    return "\n".join(rows), step


def _check_verified(db: TargetDb, mappings: Any, checks: Checklist, report: Any, *,
                    states: Optional[Mapping[str, TableTrust]] = None) -> frozenset[str]:
    """Row-level proof that each table matched DSQL since its last reload and the last checkpoint
    reset (continuous verify, 19-12; D44). The baseline check at the first init compares row counts
    only; a table that never matched may differ from the start without anything showing it.

    ``states``: each table's trust state (``trust.table_states``); read here when not given. A
    table a resync holds is the resync check's, not this one's.

    Verify cannot search some tables for target rows DSQL lacks (their target key does not map
    back): the status document names them with why (``verify.extra_rows_not_checked``), and so
    do the empty mismatches verify before D91 recorded (``verify_log.unsearched``). Such a table
    gets no new match, and a pass that finds no difference records nothing (D91): waiting or
    verifying again changes nothing, so each case says so instead of "never verified" or "verify
    again". A match from before does not speak for target-only rows since, so it fails too.

    A table not verified since a purge of pending dead letters (``TableTrust.purged``, batch B's
    D17) is listed apart from the reset ones, with the purge named and the same remedy: verify it
    (``--force`` accepts it, recorded with the rollback).

    Returns the tables it found not proven equal to DSQL: line 1 of the dry run counts them."""
    listed, searched_count = _listed_unsearched(report)
    tables = sorted(k for k, m in mappings.tables.items() if m.replicable)
    entries = verify_log.entries(db)
    db.rollback()
    if states is None:
        # Without the reloads and resets: what verify_log alone says (trust's judgement with neither).
        states = {k: TableTrust(k, "differs" if entries[k].mismatching else
                                "verified" if entries[k].last_match_ts_ns is not None else "never",
                                entries[k].last_match_at, entries[k].last_match_ts_ns, None, None,
                                entries[k].last_match_ts_ns) for k in tables if k in entries}
    unsearched = verify_log.unsearched(entries, listed)

    def state(key: str) -> str:
        found = states.get(key) if states is not None else None
        return found.state if found is not None else "never"

    held = [k for k in tables if state(k) in ("reloading", "reload_unfinished")]
    differing = [k for k in tables if state(k) == "differs" and k not in unsearched]
    stuck = [k for k in tables if state(k) == "differs" and k in unsearched]   # no pass can clear its mismatch
    never = [k for k in tables if state(k) == "never" and k not in unsearched]
    reloaded = [k for k in tables if state(k) == "not_verified_since_reload" and k not in unsearched]
    reset = [k for k in tables if state(k) == "not_verified_since_reset" and k not in unsearched]
    purge_of = {k: found.purged for k in reset if (found := states.get(k)) is not None and found.purged is not None}
    purged = [k for k in reset if k in purge_of]
    reset = [k for k in reset if k not in purge_of]
    standing: list[Purge] = []
    if purged:
        # Every purge that still stands for them (the count adds up), not only each one's newest.
        standing = trust.standing_purges(states, dlq_purge.read(db), purged) or list(purge_of.values())
        db.rollback()
    cannot = [k for k in tables if k in unsearched
              and state(k) in ("never", "not_verified_since_reload", "not_verified_since_reset")]
    since = [k for k in tables if k in unsearched and state(k) == "verified"]
    unnamed = searched_count - len(listed)

    def named(keys: list[str]) -> _Every:
        return _every([f"{k} ({unsearched[k]})" for k in keys], sep="; ", counted=False)

    def tables_of(keys: list[str]) -> str:
        return count(len(keys), "table")

    def tables_of_n(n: int) -> str:
        return count(n, "table")

    # The screen's rows (G10-01, G10-01b, canonical 4): the tables not verified yet as one row, the
    # tables that differ as one or two, those no pass can clear as one; the items stay as they are
    # for --json and the log.
    waiting = len(never) + len(reloaded) + len(reset) + len(purged)
    if _verifying(report):
        unverified: tuple[str, Step] = (f"{tables_of_n(waiting)} {_be(waiting)} not verified yet (verification is "
                                        "running)", WAIT_VERIFIED)
    else:
        unverified = (f"{tables_of_n(waiting)} {'was' if waiting == 1 else 'were'} never verified against DSQL",
                      (f"compare {_them(waiting)} with DSQL", (dfr("verify"),)))
    blocked = len(stuck) + len(cannot) + len(since) + max(unnamed, 0)
    cannot_row = f"{tables_of_n(blocked)} cannot be verified (their key does not map back to DSQL)"
    rows = _differing_rows(db, mappings, entries, differing)
    shown = {"unverified": False, "cannot": False}

    def merged(kind: str, text: str) -> str:
        """The row's text for the first item of a merged row, ``""`` for the rest."""
        if shown[kind]:
            return ""
        shown[kind] = True
        return text

    if differing:
        n = len(differing)
        short, step = rows
        every = _every(differing)
        _add(checks, "fail", "verified", f"{tables_of(differing)} differed from DSQL at {_their(n)} last verification: "
             + every.cut, "compare again, then decide which side is right",
             commands=(_verify_tables(differing),), short=short, step=step, whole=(every,))
    if stuck:
        n = len(stuck)
        every = named(stuck)
        _add(checks, "fail", "verified", f"{tables_of(stuck)} differed from DSQL at {_their(n)} last verification, and "
             f"verify cannot clear that: it cannot search {_them(n)} for target rows DSQL lacks, so it records "
             "no match: " + every.cut,
             "this lists the differences; repair them, then make the key map back (runbook, Verification) and "
             "verify again, or check by hand and accept with --force", commands=(_verify_tables(stuck),),
             short=merged("cannot", cannot_row), step=MISMATCH_NEXT, whole=(every,))
    if never:
        n = len(never)
        every = _every(never)
        _add(checks, "fail", "verified", f"{tables_of(never)} {'has' if n == 1 else 'have'} never been verified against "
             "DSQL: " + every.cut, f"verify {_them(n)} now (or wait for continuous verification), or "
             "accept it with --force", commands=(_verify_tables(never),),
             short=merged("unverified", unverified[0]), step=unverified[1], whole=(every,))
    if reloaded:
        n = len(reloaded)
        every = _every(reloaded)
        _add(checks, "fail", "verified", f"{tables_of(reloaded)} {_be(n)} not verified since {_their(n)} reload: "
             + every.cut, f"verify {_them(n)}", commands=(_verify_tables(reloaded),),
             short=merged("unverified", unverified[0]), step=unverified[1], whole=(every,))
    if purged:
        n = len(purged)
        every = _every(purged)
        _add(checks, "fail", "verified", f"{tables_of(purged)} {_be(n)} not verified since "
             + _purge_named(standing) + ": " + every.cut,
             f"verify {_them(n)}", commands=(_verify_tables(purged),),
             short=merged("unverified", unverified[0]), step=unverified[1], whole=(every,))
    if reset:
        n = len(reset)
        every = _every(reset)
        _add(checks, "fail", "verified", f"{tables_of(reset)} {_be(n)} not verified since the last checkpoint reset: "
             + every.cut, f"verify {_them(n)}", commands=(_verify_tables(reset),),
             short=merged("unverified", unverified[0]), step=unverified[1], whole=(every,))
    if cannot:
        n = len(cannot)
        every = named(cannot)
        _add(checks, "fail", "verified", f"{tables_of(cannot)} can never be verified: verify found no missing or "
             f"different rows but cannot search {_them(n)} for target rows DSQL lacks, so it records no match: "
             + every.cut, UNSEARCHABLE_ACTION, short=merged("cannot", cannot_row), step=MISMATCH_NEXT,
             whole=(every,))
    if since:
        n = len(since)
        every = named(since)
        _add(checks, "fail", "verified", f"{tables_of(since)} matched DSQL before, but later verifications could "
             f"not search {_them(n)} for target rows DSQL lacks, so that match no longer speaks for "
             f"{_them(n)}: " + every.cut, UNSEARCHABLE_ACTION, short=merged("cannot", cannot_row),
             step=MISMATCH_NEXT, whole=(every,))
    if unnamed > 0:
        _add(checks, "fail", "verified", f"{unnamed:,} more {'table' if unnamed == 1 else 'tables'} cannot be searched "
             f"for target rows DSQL lacks; the status document names only {len(listed)}", "to name them all",
             commands=(dfr("rollback", "--verify"),), short=merged("cannot", cannot_row), step=MISMATCH_NEXT)
    if not (differing or stuck or never or reloaded or reset or purged or cannot or since or held or unnamed > 0) \
            and tables:
        oldest = min(entries[k].last_match_at for k in tables if k in entries)  # type: ignore[type-var]
        assert oldest is not None, "every verified table has a last_match_at"
        checks.add("ok", "verified", f"{tables_of(tables)} matched DSQL; the oldest match is from "
                   f"{when(oldest, _now())}")
    return frozenset([*differing, *stuck, *never, *reloaded, *purged, *reset, *cannot, *since])


def _purged_text(standing: Sequence[Purge], now: datetime) -> str:
    """``3 purged unapplied 10:04 UTC by alice``; several purges: ``5 purged unapplied, the last
    10:04 UTC by alice`` (the dead letters row, batch B's D16-D17)."""
    newest = dlq_purge.latest(standing)
    assert newest is not None, "a purge stands"
    number = sum(p.count for p in standing)
    several = len({(p.at, p.by) for p in standing}) > 1
    return (f"{number:,} purged unapplied{', the last' if several else ''} {when(newest.at, now, ago=False)} "
            f"by {newest.by}")


def _purge_named(standing: Sequence[Purge]) -> str:
    """``the dead-letter purge at 10:04 UTC by alice (3 changes never applied)``; of several
    (``trust.standing_purges``): ``a dead-letter purge, the last at 10:04 UTC by alice (5 changes
    never applied)``."""
    newest = dlq_purge.latest(standing)
    assert newest is not None, "a purge stands"
    number = sum(p.count for p in standing)
    several = len({(p.at, p.by) for p in standing}) > 1
    opening = "a dead-letter purge, the last" if several else "the dead-letter purge"
    return (f"{opening} at {_moment(newest.at)} by {newest.by} "
            f"({count(number, 'change')} never applied)")


def _quick_checks(cfg: ReplicatorConfig, db: TargetDb, report: Any, checks: Checklist, *,
                  dry_run: bool = False, resync: Optional[resync_run.ResyncState] = None,
                  states: Optional[Mapping[str, TableTrust]] = None, again: Optional[Command] = None) -> _Quick:
    """The checks whose answer can change while the slow ones (orphan scan, --verify) and the
    terminal's questions run: lag and replication on, application writes, holds, dead letters,
    incomplete transactions, and the resync. ``--apply`` runs them again right before the freeze
    and compares what they found. ``resync``: the newest resync as this look read it, kept for
    that comparison; the first look's check of it is ``_check_resync``'s. ``states``: the first
    look's trust states, whose standing dead-letter purges the dead letters row names (D17); the
    purge record itself is read here each time, for the comparison (D19). ``again``: the command
    the writes check gives to check again (``_again``)."""
    lag_kind, lag = _check_lag(cfg, db, report, checks)
    writes, application = _check_writes(cfg, report, checks, dry_run=dry_run, again=again)
    heals = {"lag"} if lag_kind in ("behind", "no_canary") else set()     # replication is on in both
    if not dry_run and (writes == "flowing" or writes == "unknown" and _status_heals(report)):
        heals.add("writes")
    pass_at = _writes_pass_at(report.doc, cfg) if writes == "flowing" else None
    holds, oldest = hold.count(db)
    pending = dlq.pending_count(db)
    counts = ledger.counts(db)
    purges = dlq_purge.read(db)
    db.rollback()
    standing = trust.standing_purges(states or {}, purges)
    purged = _purged_text(standing, _now()) if standing else ""
    if holds:
        # The oldest age next to the timeout usually tells a change still on its way (minutes)
        # from a value DSQL accepted twice: no change in the stream frees that one by itself.
        age = f"oldest {format_duration(oldest)}; " if oldest is not None else ""
        _add(checks, "fail", "holds", f"{count(holds, 'record')} {'waits' if holds == 1 else 'wait'} on a UNIQUE "
             f"conflict ({age}hold timeout {format_duration(cfg.policy.hold_timeout_seconds)})",
             "wait a few minutes; one older with no lag is usually a duplicate DSQL allowed: status names the "
             "constraint (fix the data in DSQL or review the target constraint); after the timeout it is a "
             "dead letter", commands=(dfr("status", "--verbose"), dlq_list_command()),
             short=f"{count(holds, 'record')} {'waits' if holds == 1 else 'wait'} on a UNIQUE conflict",
             step=("see which constraint holds them", (dfr("status", "--verbose"),)))
    else:
        checks.add("ok", "holds", "none")
    if pending:
        _add(checks, "fail", "dead letters", f"{count(pending, 'record')} {'was' if pending == 1 else 'were'} not "
             "applied" + (f"; {purged.replace(' purged', ' more purged', 1)}" if purged else ""),
             "see it, fix the cause, then replay it" if pending == 1 else
             "see them, fix the cause, then replay them (for one record, --id N in place of --all)",
             commands=(dlq_list_command(), dfr("admin", "dlq", "replay", "--all")),
             short=f"{count(pending, 'record')} {'was' if pending == 1 else 'were'} not applied (dead letters)",
             step=(f"see {_them(pending)}", (dlq_list_command(),)))
    else:
        checks.add("ok", "dead letters", "none pending" + (f"; {purged}" if purged else ""))
    incomplete, open_tx = counts.get("incomplete", 0), counts.get("open", 0)
    tx_text = f"{counts.get('complete', 0):,} complete · {open_tx:,} open · {incomplete:,} incomplete"
    if incomplete:
        _add(checks, "fail", "transactions", tx_text + ": some DSQL transactions are only partly on the target",
             "see them; replay the missing records or acknowledge them",
             commands=(transactions_show_command(),),
             short=f"{count(incomplete, 'DSQL transaction')} {_be(incomplete)} only partly on the target",
             step=(f"see {_them(incomplete)}", (transactions_show_command(),)))
    elif open_tx:
        checks.add("warn", "transactions", tx_text + ": records of open transactions are still arriving")
    else:
        checks.add("ok", "transactions", tx_text)

    return _Quick(lag_kind, holds, pending, incomplete, lag, writes, application, resync, frozenset(heals), pass_at,
                  purges)


def _status_heals(report: Any) -> bool:
    """The writes check's "not measured" heals by itself (D10) while replication is on and its
    status is either not written yet by a replicator started under ``_STARTING_SECONDS`` ago, or
    late by at most a minute past ``STALE_CACHE_SECONDS``: the replicator writes it every minute.
    Later than that, something keeps it from writing it (status says what), and waiting does not
    help."""
    doc = report.doc
    if not (doc.get("process") or {}).get("alive"):
        return False
    cache = doc.get("cache") or {}
    age = cache.get("age_seconds")
    if cache.get("present") and doc.get("updated_at") is not None and age is not None:
        return age <= STALE_CACHE_SECONDS + 60
    process = doc.get("process") or {}
    started = process.get("started_at")
    if started:
        now = getattr(report, "now", None) or _now()
        return (now - datetime.fromisoformat(started)).total_seconds() < _STARTING_SECONDS
    # No status written yet, so no started_at (only the replicator's status carries it): its age is
    # the lease's, which every start takes anew (status_cmd.assemble's lease_held_seconds).
    held = process.get("lease_held_seconds")
    return held is not None and held < _STARTING_SECONDS


def _writes_pass_at(doc: Mapping[str, Any], cfg: ReplicatorConfig) -> Optional[datetime]:
    """When the writes check passes if no application write arrives after the last one (D11): the
    first status the replicator writes (every minute after the one read, ``updated_at + k·60s``,
    k >= 1) that is later than the last change plus the check's window and the lag it was applied
    with (``_check_writes``), and no earlier than two clock minutes after the minute the replicator
    applied it in: ``rows_1m`` counts the whole minute before the status (``supervisor/metrics``).
    None when the document does not say when the last change was applied."""
    lag = doc.get("lag") or {}
    last, updated = lag.get("last_applied_at"), doc.get("updated_at")
    if not last or not updated:
        return None
    try:
        committed, moment = datetime.fromisoformat(last), datetime.fromisoformat(updated)
    except ValueError:
        return None
    late = max(lag.get("canary_seconds") or 0.0, (lag.get("max_millis_behind") or 0) / 1000, 0.0)
    edge = committed + timedelta(seconds=2 * cfg.evidence.canary_interval_seconds + late)
    applied = committed + timedelta(seconds=late)        # about when the replicator applied it: its minute counts
    minute = applied.replace(second=0, microsecond=0) + timedelta(seconds=120)
    after_edge = math.floor((edge - moment).total_seconds() / 60) + 1          # strictly later than the edge
    after_minute = math.ceil((minute - moment).total_seconds() / 60)
    return moment + timedelta(seconds=60 * max(1, after_edge, after_minute))


def _open_dsql(cfg: ReplicatorConfig, services: Services, checks: Checklist) -> Optional[TargetDb]:
    try:
        return services.open_dsql(cfg)
    except Exception as exc:  # noqa: BLE001 - DSQL being down is a reason to roll back, not to stop
        what = getattr(exc, "what", None) or str(exc).strip() or type(exc).__name__
        checks.add("info", "DSQL", f"not reachable ({what[:200]}): orphans of FKs DSQL does not enforce "
                   "cannot be looked up there")
        return None


def _check_lag(cfg: ReplicatorConfig, db: TargetDb, report: Any,
               checks: Checklist) -> tuple[Optional[str], dict[str, Any]]:
    """Live lag from the canary row, not the cached status (18-2, D26). Returns why it failed
    (``_Quick.lag_kind``; None when it passed) and the lag details.

    The newest canary arrived ``lag`` after it was written. A canary is written every
    ``canary_interval_seconds``; if none newer has arrived, the next one is at least
    ``age - interval`` late. The larger of the two bounds the current lag from below."""
    threshold = cfg.rollback.lag_threshold_seconds
    doc = report.doc
    behind = (doc.get("lag") or {}).get("max_millis_behind")
    result: dict[str, Any] = {"threshold_seconds": threshold, "max_millis_behind": behind}
    shards_note = "confirm that every open shard is behind 0.0s, then accept it with --force"
    if not (doc.get("process") or {}).get("alive"):
        _add(checks, "fail", "lag", "replication is not running: changes still in Kinesis are not being applied",
             "start replication and wait until status says READY", commands=(dfr("start"), dfr("status", "--wait")),
             short="replication is not running: changes still in Kinesis are not applied",
             step=("start replication", (dfr("start"),)))
        return "not_running", result
    if not cfg.evidence.canary:
        _add(checks, "fail", "lag", "evidence.canary is off: the lag cannot be measured", shards_note,
             commands=(dfr("status", "--verbose"),), short="the lag cannot be measured (evidence.canary is off)",
             step=_help("canary_unmeasured"))
        return "canary_off", result
    live = canary.read_live(db)
    db.rollback()
    if live is None:
        _add(checks, "fail", "lag", "no canary has reached the target yet", "wait for the first canary",
             commands=(dfr("status", "--watch"),), hint="passes when the first canary arrives",
             short="no canary has reached the target yet", step=("wait for the first canary", (dfr("status", "--wait"),)))
        return "no_canary", result
    last_lag, age = live.last_lag_seconds, live.age_seconds
    bound = live.lag_bound(cfg.evidence.canary_interval_seconds)
    result.update(canary_seconds=round(bound, 3), last_canary_lag_seconds=round(last_lag, 3),
                  last_canary_age_seconds=round(age, 3))
    writer_ok = (doc.get("lag") or {}).get("canary_writer_ok")
    # In status's seconds (``behind 0.0s``), never milliseconds (the 2026-12-20 retest): one figure
    # read two ways next to each other made the reader convert.
    shards = f", shards up to {status_cmd.seconds_text(behind / 1000)} behind" if behind is not None else ""
    if writer_ok is False:
        error = (doc.get("lag") or {}).get("canary_writer_error") or "unknown error"
        _add(checks, "fail", "lag", f"the canary cannot be written to DSQL ({error[:150]}): the lag is not measured"
             + shards, "if DSQL is down: " + shards_note, commands=(dfr("status", "--verbose"),),
             short="the canary cannot be written to DSQL: the lag is not measured", step=_help("canary_writer"))
        return "writer_failed", result
    if bound > threshold:
        _add(checks, "fail", "lag", f"replication lag is at least {bound:.1f}s (threshold {threshold:g}s){shards}",
             "stop the application's writes to DSQL and wait for the lag to drop, or accept it with --force",
             commands=(dfr("status", "--watch"),), hint=f"passes when the lag drops under {threshold:g}s",
             short=f"replication lag is at least {bound:.1f}s (threshold {threshold:g}s)", step=_help("canary_lag"))
        return "behind", result
    if behind is not None and behind > threshold * 1000:
        # The canary travels on one shard; another can be further behind (19-8).
        far = status_cmd.seconds_text(behind / 1000)
        _add(checks, "fail", "lag", f"a shard is {far} behind the stream (threshold {threshold:g}s; "
             f"canary {bound:.1f}s)", "wait until every shard has caught up, or accept it with --force",
             commands=(dfr("status", "--verbose"),), hint=f"passes when the lag drops under {threshold:g}s",
             short=f"a shard is {far} behind the stream (threshold {threshold:g}s)",
             step=_help("shard_behind"))
        return "behind", result
    # The canary's age as every duration is written (STYLE rule 4; the review of the K6 patch).
    checks.add("ok", "lag", f"{bound:.1f}s (threshold {threshold:g}s; last canary {format_duration(max(age, 0.0))} "
               f"ago){shards}")
    return None, result


def _application(doc: dict[str, Any]) -> dict[str, Any]:
    """What the replicator's status document says about the application's changes: when the newest
    one it applied was committed in DSQL (``lag.last_applied_at``; canary rows do not count), the
    rows applied in the minute before, and the moment of the document."""
    return {"last_change_at": (doc.get("lag") or {}).get("last_applied_at"),
            "rows_1m": (doc.get("throughput") or {}).get("rows_1m"),
            "status_updated_at": doc.get("updated_at")}


def _check_writes(cfg: ReplicatorConfig, report: Any, checks: Checklist, *, dry_run: bool = False,
                  again: Optional[Command] = None) -> tuple[Optional[str], dict[str, Any]]:
    """Whether the application still writes to DSQL: every change committed there after the
    freeze stays there. Returns why it failed (``_Quick.writes``; None when it passed) and what
    the replicator's status document says (``_application``). In a dry run (D41, S44) what would
    fail is a look (``--apply`` and the terminal still refuse it): a rehearsal runs while the
    application writes.

    The canary arrives every ``canary_interval_seconds`` while the replicator keeps up, so when no
    application change was committed within twice that before the document was written, and no
    application row was applied in the minute before it (``rows_1m``: an application that writes
    less often than the window shows there), the application had stopped writing by then. The
    document is up to a minute old (the replicator writes it every minute): a change it does not
    show yet comes from writes it showed still arriving, or from writes started again after they
    stopped; ``--apply`` asks again right before the freeze, and refuses a change newer than any the
    first look saw (``_Quick.wrote_since``). ``last_applied_at`` is the change's commit time in
    DSQL; the replicator applied it about the lag later: the canary lag of the document, or the
    shards' lag behind the stream when that is larger or the canary lag is not measured (a lag
    accepted with --force can be longer than the window). While a backlog drains the changes applied
    are old ones: this check fails with the lag check until the backlog is gone. ``again``: the
    command that checks again (``dfr rollback``; in a ``--wait`` run, its ``--wait`` form)."""
    again = again or dfr("rollback")
    doc = report.doc
    window = 2 * cfg.evidence.canary_interval_seconds
    lag = doc.get("lag") or {}
    found = {**_application(doc), "window_seconds": window, "canary_seconds": lag.get("canary_seconds")}
    failing = "warn" if dry_run else "fail"
    if not (doc.get("process") or {}).get("alive"):
        checks.add("info", "writes", "not measured: replication is not running")
        return "not_running", found
    cache = doc.get("cache") or {}
    age = cache.get("age_seconds")
    updated = found["status_updated_at"]
    if not cache.get("present") or updated is None or (age is not None and age > STALE_CACHE_SECONDS):
        late = "yet" if not cache.get("present") or updated is None or age is None else f"for {format_duration(age)}"
        heals = _status_heals(report)
        _add(checks, failing, "writes", f"not measured: the replicator has not written its status {late}",
             "wait a minute and check again (status says why the replicator's status is late), or accept it "
             "with --force once nothing writes to DSQL any more", commands=(dfr("status"), again),
             hint="passes when the replicator writes its status (every minute)" if heals else None,
             # One line at "  ✗ " (73 of 76 columns): "the application's" made it 79.
             short=None if dry_run else "application writes are not measured (the replicator's status is late)",
             step=None if dry_run else ("wait a minute, then check again", (again,)))
        return "unknown", found
    now = getattr(report, "now", None)
    moment = datetime.fromisoformat(updated)
    last = found["last_change_at"]
    if last is None:
        started = (doc.get("process") or {}).get("started_at")
        since = (f" since the replicator started at {when(datetime.fromisoformat(started), now or _now())}"
                 if started else "")
        checks.add("ok", "writes", f"no application change applied{since}")
        return None, found
    applied = datetime.fromisoformat(last)
    quiet = (moment - applied).total_seconds()
    stamp = when(applied, now or _now())
    applied_late = max(found["canary_seconds"] or 0.0, (lag.get("max_millis_behind") or 0) / 1000, 0.0)
    rows = found["rows_1m"] or 0
    if quiet <= window + applied_late or rows > 0:
        # When it passes (D11), on the screen only: the dry run's look says it too, since its remedy
        # says "check again once it passes" (WRITES_ACTION).
        passes = _writes_pass_at(doc, cfg)
        hint = (f"passes from about {when(passes, now or _now(), ago=False)} if no write arrives"
                if passes is not None else None)
        if dry_run:
            ago = format_duration(max(((now or _now()) - applied).total_seconds(), 0.0))
            checks.add("warn", "writes", f"the application changed DSQL {ago} ago: a rollback now would leave those "
                       "changes in DSQL (--apply refuses while they arrive)",
                       f"before a real rollback, {WRITES_ACTION}", commands=(again,), hint=hint)
            return "flowing", found
        ago = format_duration(max(((now or _now()) - applied).total_seconds(), 0.0))
        _add(checks, "fail", "writes", f"the application still writes to DSQL: last application change applied at "
             f"{stamp}, {format_duration(max(quiet, 0.0))} before the replicator's last status"
             + (f"; {count(rows, 'row')} applied in the last minute" if rows else ""), WRITES_ACTION,
             commands=(again,), hint=hint, short=f"the application still writes to DSQL (its last change {ago} ago)",
             step=("stop the application's writes to DSQL, then check again", (again,)))
        return "flowing", found
    checks.add("ok", "writes", f"no application change applied in the {format_duration(window)} before the "
               f"replicator's last status, and no row in the minute before it; the last at {stamp}")
    return None, found


def _wrote_since(last: _Quick, first: _Quick) -> Check:
    """The writes check right before the freeze when the replicator applied a change newer than any
    the first look saw (``_Quick.wrote_since``), though this look passed on its own."""
    def at(value: str) -> str:
        return when(datetime.fromisoformat(value), _now())

    before = first.application.get("last_change_at")
    saw = f"the first look's last was committed at {at(before)}" if before else "the first look saw none"
    return Check("fail", "writes", f"the application wrote to DSQL again: a change committed at "
                 f"{at(last.application['last_change_at'])} was applied; {saw}", WRITES_ACTION, (dfr("rollback"),),
                 short="the application wrote to DSQL again since the checks")


def _resync_since(last: _Quick, first: _Quick) -> Check:
    """The resync check right before the freeze when a resync started since the first look, or the
    interrupted one it found runs again (``_Quick.resync_started_since``): who started it and
    when, then what it does now. --force accepted what the first look found, not this resync,
    so its remedy does not offer --force; the refusal's next is to check again."""
    state = last.resync
    assert state is not None and state.run is not None, "a resync was read right before the freeze"
    run = state.run
    seen = first.resync.run if first.resync is not None else None
    who = (f"by {run.by} " if run.by else "") + f"at {_moment(run.started_at)}"
    if seen is not None and (seen.run_id, seen.started_at) == (run.run_id, run.started_at):
        what = f"the interrupted resync the checks found runs again: started {who}"
    else:
        what = f"a resync started since the checks: {who}"
    if state.running:
        doing = f"reloading {state.current.table_key}" if state.current is not None else f"on {_cut(run.tables, 3)}"
        return Check("fail", "resync", f"{what}, {doing}; a rollback now freezes a half-reloaded table",
                     "wait for it to end", (RESYNC_WAIT,), short=f"{what.split(':')[0]}: it is running")
    ended = f"ended at {_moment(run.finished_at)}" if run.finished_at is not None else "was interrupted"
    return Check("fail", "resync", f"{what}, on {_cut(run.tables, 3)}, and {ended}; the checks are from before "
                 "its reload", short=f"{what.split(':')[0]}: the checks are from before its reload")


def _vouch_by_verification(db: TargetDb, scans: list[integrity.OrphanScan], mappings: Any, *,
                           cutover_at: Optional[datetime], now: datetime,
                           listed: Optional[dict[str, str]] = None) -> None:
    """More orphans than samples, every sample an orphan in DSQL too: ask the last verifications
    of the child and the parent table about the rest (``integrity.verification_coverage``, D87).
    ``now`` is taken after the scan, which can take long: GC's cutoff moves on meanwhile.
    ``listed``: the tables continuous verify cannot search for target rows DSQL lacks (D91)."""
    pending = [s for s in scans if s.needs_coverage]
    if not pending:
        return
    parents = {m.target_key: m.source_key for m in mappings.tables.values() if m.replicable and m.target_key}
    keys = {s.source_key for s in pending} | {parents[s.ref_table] for s in pending if s.ref_table in parents}
    entries = verify_log.entries(db, keys)                                  # keyed by the DSQL table
    unsearched = verify_log.unsearched(entries, listed)
    cutover = None if cutover_at is None else _epoch_ns(cutover_at)
    horizon = cutoff_ns(now, SHORTEST_KINESIS_RETENTION)

    def coverage(source_key: Optional[str], target_key: str, table: str) -> integrity.Coverage:
        if source_key is None:
            return integrity.Coverage(False, f"the {table} table is not replicated: no verification speaks for it")
        return integrity.verification_coverage(entries.get(source_key),
                                               partial(verify_log.changes_since, db, target_key),
                                               cutover_ns=cutover, horizon_ns=horizon, table=table,
                                               unsearched=unsearched.get(source_key))

    for scan in pending:
        scan.ref_source_key = parents.get(scan.ref_table)
        scan.coverage = integrity.both_cover(coverage(scan.source_key, scan.table_key, "child"),
                                             partial(coverage, parents.get(scan.ref_table), scan.ref_table, "parent"))
    db.rollback()


def _epoch_ns(moment: datetime) -> int:
    """The DSQL time form (ns since the epoch) of an aware datetime, exactly."""
    return (moment - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1) * 1000


def _report_orphans(scans: list[integrity.OrphanScan], checks: Checklist) -> None:
    if not scans:
        checks.add("info", "orphans", "no foreign keys on replicated tables")
        return
    clean = [s for s in scans if not s.orphans and s.error is None]
    rows = sum(s.rows_scanned for s in scans)
    for scan in scans:
        if scan.error is not None:
            _add(checks, "fail", "orphans", f"{scan.name}: scan failed: {scan.error}",
                 short=f"the orphan scan of {scan.name} failed", step=CHECK_AGAIN_NEXT)
            continue
        if not scan.orphans:
            continue
        enforced = {True: "DSQL enforces this FK", False: "DSQL does not enforce this FK",
                    None: "DSQL FK unknown"}[scan.source_enforced]
        samples = ", ".join(integrity.key_label(k) for k in scan.samples[:5])
        detail = f"{scan.name} → {scan.ref_table}: {count(scan.orphans, 'orphan row')} ({enforced}); keys {samples}"
        coverage = scan.coverage
        if not scan.blocking:
            one = scan.orphans == 1
            why = (f"DSQL has the same {'orphan, so it is' if one else 'orphans, so they are'} not a replication "
                   "error" if coverage is None else
                   f"the {count(len(scan.samples), 'sample')} {_be(len(scan.samples))} "
                   f"{'an orphan' if len(scan.samples) == 1 else 'orphans'} in DSQL too and {coverage.reason}: "
                   "not a replication error")
            checks.add("warn", "orphans", f"{detail}: {why}")
            continue
        if scan.in_dsql:
            detail += (f"; {scan.confirmed_in_dsql} of {count(len(scan.in_dsql), 'sample')} "
                       f"{'is an orphan' if scan.confirmed_in_dsql == 1 else 'are orphans'} in DSQL too")
        commands: tuple[Command, ...] = ()
        if coverage is not None:
            detail += f"; the other {scan.unsampled:,} were not looked up and {coverage.reason}"
            tables = [k for k in (scan.source_key, scan.ref_source_key) if k]
            # Verifying again cannot help a table verify cannot search for target rows DSQL lacks (D91).
            if coverage.unsearchable:
                action = ("no verification can speak for them until the key maps back (runbook, Verification): "
                          "check the orphans by hand and accept them with --force")
            else:
                action = ("once nothing writes to DSQL and the lag is 0, verify both tables (without "
                          "--skip-extra-rows), then check again; or accept them with --force")
                commands = (_verify_tables(tables), dfr("rollback"))
        else:
            action = ("orphans are normal while changes are in flight: check that the lag is 0 and run it again; if "
                      "they remain, verify the table")
            commands = (_verify_tables([scan.source_key]),)
        _add(checks, "fail", "orphans", detail, action, commands=commands,
             short=f"{scan.name} → {scan.ref_table}: {count(scan.orphans, 'orphan row')}",
             step=("verify the tables, then check again", commands[:1]) if commands else CHECK_AGAIN_NEXT)
    checks.add("ok" if len(clean) == len(scans) else "info", "orphans",
               f"{count(len(scans), 'foreign key')} scanned ({count(rows, 'row')}): {len(clean)} without orphans")


def _verify(cfg: ReplicatorConfig, services: Services, checks: Checklist) -> Optional[dict[str, Any]]:
    from .verify_cmd import run_verify

    buffer = io.StringIO()
    try:
        run_verify(cfg, services, tables=None, chunk_rows=None, rps=None, as_of_replicated=True, extra=True,
                   out=buffer, as_json=True)
        result = json.loads(buffer.getvalue())
    except Exception as exc:  # noqa: BLE001 - DSQL may be down; the check fails, --force can accept it
        what = getattr(exc, "what", None) or str(exc).strip() or type(exc).__name__
        _add(checks, "fail", "verify", f"could not verify: {what[:300]}", "fix the cause, or roll back without "
             "--verify", short="the tables could not be verified", step=("fix the cause, then verify", (dfr("verify"),)))
        return {"ok": False, "error": what}
    tables = result.get("tables", [])
    # Differences, not "not ok": a table whose extra rows cannot be searched has none to repair (D91).
    differing = [t["table"] for t in tables if t.get("missing") or t.get("different") or t.get("extra")]
    # verify names a table it could not compare (an error) and the tables a lost connection left
    # out: not verified, which is neither a difference nor a table that cannot be searched.
    failed = [t["table"] for t in tables if t.get("error")] + list(result.get("not_compared") or [])
    cannot = [t for t in tables if t["table"] not in differing and not t.get("ok") and not t.get("error")]
    if failed:
        every = _every(failed)
        _add(checks, "fail", "verify", f"{count(len(failed), 'table')} could not be verified: " + every.cut,
             f"verify {_them(len(failed))} again once DSQL and the target answer",
             commands=(_verify_tables(failed),), short=f"{count(len(failed), 'table')} could not be verified",
             step=_one_line_verify(failed, f"verify {_them(len(failed))} again", "verify every table again"),
             whole=(every,))
    if differing:
        differ = "differs" if len(differing) == 1 else "differ"
        every = _every(differing)
        _add(checks, "fail", "verify", f"{count(len(differing), 'table')} {differ} from DSQL: " + every.cut,
             "compare again, then decide which side is right", commands=(_verify_tables(differing),),
             short=f"{count(len(differing), 'table')} {differ} from DSQL", step=MISMATCH_NEXT, whole=(every,))
    if cannot:
        every = _every([f"{t['table']} ({t.get('extra_rows_not_checked')})" for t in cannot], sep="; ",
                        counted=False)
        _add(checks, "fail", "verify", f"{count(len(cannot), 'table')} {'has' if len(cannot) == 1 else 'have'} no "
             "missing or different rows but cannot be "
             "searched for target rows DSQL lacks: " + every.cut,
             UNSEARCHABLE_ACTION, short=f"{count(len(cannot), 'table')} cannot be verified (their key does not map "
             "back to DSQL)", step=MISMATCH_NEXT, whole=(every,))
    if not differing and not cannot and not failed:
        checks.add("ok", "verify", f"{count(len(tables), 'table')} {'matches' if len(tables) == 1 else 'match'} "
                   "DSQL (as of replicated)")
    return result


# --------------------------------------------------------------------------- plan


def _plan(cfg: ReplicatorConfig, db: TargetDb, catalogs: CatalogState, found: _Findings, *, gate: bool) -> None:
    checks, margin = found.checks, cfg.rollback.sequence_margin
    found.generators = sequences.plan(db, catalogs.mappings, catalogs.target, catalogs.dsql, margin)
    for g in found.generators:
        if g.note and "descending" not in g.note:
            _add(checks, "fail" if gate else "warn", "sequences", f"{g.label}: {g.note}",
                 short=f"{g.label}: {g.note}" if gate else None, step=CHECK_AGAIN_NEXT if gate else None)
    # Only a generator the rollback moves to max + margin (next <= max): InnoDB moved a MySQL one
    # past max by itself, so the margin would change nothing (re-test P-16; spec 18-5).
    identity_keys = [g for g in found.generators if g.dsql_identity and g.needed]
    if identity_keys and margin < sequences.DSQL_LARGE_CACHE:
        raise_margin = config_set(f"rollback.sequence_margin={sequences.DSQL_LARGE_CACHE}")
        _add(checks, "warn", "sequences", f"DSQL generates {count(len(identity_keys), 'key column')} itself ("
             + ", ".join(g.label for g in identity_keys[:3]) + f"): with CACHE {sequences.DSQL_LARGE_CACHE} or "
             "more, values DSQL issued but has not delivered can be far above the target's max",
             f"rollback.sequence_margin is {margin}; set it to at least the DSQL cache size",
             commands=(raise_margin,),
             short=f"rollback.sequence_margin {margin} may be under the keys DSQL has cached",
             step=("raise rollback.sequence_margin to the DSQL cache size", (raise_margin,)))
    saved = triggers.saved(db, pending_only=True)
    db.rollback()
    found.trigger_checks = integrity.trigger_compatibility(db, saved, catalogs.target)
    broken = [item for item in found.trigger_checks if item.problems]
    for item in broken:
        _add(checks, "fail" if gate else "warn", "triggers", f"{item.trigger}: " + "; ".join(item.problems),
             "fix the table or the saved definition before the application needs "
             + ("this trigger" if len(broken) == 1 else "these triggers"),
             short=f"trigger {item.trigger} cannot be created again as saved", step=CHECK_AGAIN_NEXT)
    n = len(saved)
    if saved and not broken:
        checks.add("ok", "triggers", f"{count(n, 'saved trigger')} can be created again")
    if saved and not cfg.rollback.restore_triggers:
        # A database dfr did not make: its owner's, as on its other screens (F-UX-04).
        checks.add("warn", "triggers", f"{count(n, 'saved trigger')} {_be(n)} left for "
                   f"{found.existing + chr(39) + 's owner' if found.existing else 'a DBA'} "
                   f"(rollback.restore_triggers: false): rollback --apply prints {_their(n)} statements",
                   f"create {_them(n)} as {_their(n)} definer right after the rollback, before the application writes")
    elif saved and db.dialect.is_mysql:
        row = db.fetchone("SELECT CURRENT_USER()")
        db.rollback()
        me = str(row[0]) if row else "the rollback account"
        name, _, host = me.partition("@")
        others = [t for t in saved if t.definer and t.definer.replace("`", "").replace("'", "") != f"{name}@{host}"]
        found.me = me if row else None
        found.other_definers = frozenset(t.name for t in others)
        if others and found.existing:
            # A database dfr did not make (NC-68): each comes back only as its own definer, never as
            # the rollback account; one it may not create so is printed for the owner.
            k = len(others)
            example = f"({others[0].definer})" if k == 1 else f"(e.g. {others[0].definer})"
            # Kept as the definer check: --apply says it in the past once it ran (_were_recreated).
            found.definer_check = Check(
                "warn", "triggers", f"{count(k, 'trigger')} will be created again only as {_their(k)} "
                f"definer{'' if k == 1 else 's'} {example}; if {me} may not, {_their(k)} "
                f"{'statement is' if k == 1 else 'statements are'} printed for {found.existing}'s owner")
            checks.items.append(found.definer_check)
        elif others:
            k = len(others)
            example = f"({others[0].definer})" if k == 1 else f"(e.g. {others[0].definer})"
            found.definer_check = Check(
                "warn", "triggers", f"{count(k, 'trigger')} will be re-created as {me}, not as {_their(k)} definer "
                f"{example}: {_their(k)} {'body runs' if k == 1 else 'bodies run'} with {me}'s privileges",
                f"grant {me} only what the trigger {'body needs' if k == 1 else 'bodies need'}, or set "
                f"rollback.restore_triggers to false and create {_them(k)} as {_their(k)} definer",
                short=f"{count(k, 'trigger')} would run as {me}, not as {_their(k)} definer", step=_help("triggers"))
            found.account = me
            checks.items.append(found.definer_check)


# --------------------------------------------------------------------------- trust report (19-14)


def _trust(cfg: ReplicatorConfig, db: TargetDb, report: Any, catalogs: CatalogState,
           found: _Findings) -> dict[str, Any]:
    doc = report.doc
    counts = ledger.counts(db)
    holds, _ = hold.count(db)
    pending = dlq.pending_count(db)
    entries = verify_log.entries(db)
    baseline = get_status(db, BASELINE_KEY)
    db.rollback()
    unsearched = verify_log.unsearched(entries, _listed_unsearched(report)[0])
    d = db.dialect
    tables = []
    for key, mapping in sorted(catalogs.mappings.tables.items()):
        if not mapping.replicable:
            continue
        entry = entries.get(key)
        state = found.states.get(key)
        # Counted from the time the match is valid as of, only for a table that is verified: the rows a
        # resync wrote after a match are not changes since it (H29).
        after = state.changes_after if state is not None else None
        since: Optional[int] = None
        if after is not None:
            row = db.fetchone(f"SELECT count(*) FROM {d.meta('watermark')} WHERE table_key = %s AND ts_ns > %s",
                              (mapping.target_key, after))
            since = int(row[0]) if row else None
        reload_done = state.reload_done_at if state is not None else None
        tables.append({"table": key, "target": mapping.target_key, "classification": mapping.classification.value,
                       "last_verified_at": entry.last_match_at.isoformat() if entry and entry.last_match_at else None,
                       "mismatching": bool(entry and entry.mismatching), "changes_since_verified": since,
                       "extra_rows_not_checked": unsearched.get(key), "warnings": list(mapping.warnings),
                       "trust": state.state if state is not None else "never",
                       "reload_done_at": reload_done.isoformat() if reload_done else None})
    db.rollback()
    by_class: dict[str, list[str]] = {}
    for key, mapping in sorted(catalogs.mappings.tables.items()):
        if not mapping.replicable:
            by_class.setdefault(mapping.classification.value, []).append(key)
    invariants = doc.get("invariants") or {}
    lag = found.lag.get("canary_seconds")
    return {
        "transactions": {"complete": counts.get("complete", 0), "open": counts.get("open", 0),
                         "incomplete": counts.get("incomplete", 0),
                         "untracked_records": (doc.get("ledger") or {}).get("untracked_records")},
        "dlq_pending": pending, "holds": holds,
        "canary_lag_seconds": lag, "rpo_seconds": lag,
        # On a frozen target, the replicator's last document from before the freeze.
        "last_application_change_at": _application(doc)["last_change_at"],
        "record_balance": {"ok": invariants.get("record_balance_ok"), "difference": invariants.get("record_balance")},
        "baseline": baseline,
        "tables": tables,
        "not_replicated": by_class,
        "summary": trust.summary(found.states),
    }


# --------------------------------------------------------------------------- apply


def _apply(cfg: ReplicatorConfig, db: TargetDb, services: Services, catalogs: CatalogState, found: _Findings,
           options: CutbackOptions, state: lease.LeaseState, report: Any, config_label: str, out: TextIO,
           as_json: bool, color: bool, started: float, clock: Callable[[], float], verbose: bool = False, *,
           live: Optional[LiveLine] = None, asked: bool = False, holder: Any = None) -> int:
    """``asked``: the terminal's flow got here (the word typed); else a script's ``--apply`` (no
    terminal, ``--json`` or ``--yes``), whose refusal names the forced rollback in a script's form.
    ``holder``: the rollback lock's (``_hold``), whose row says ``rolling back`` (or ``finishing``
    on a frozen target) from here, before the re-check opens its transaction."""
    blockers = list(found.checks.failures)
    if found.not_accepted or (blockers and not options.force):
        document = _document(cfg, options, report, found, state, config_label, clock() - started, refused=True)
        screen = _refused_screen(options, found, document, config_label, verbose=verbose, script=not asked)
        return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=verbose,
                     text=lambda paint: _refused_text(options, found, document, config_label, script=not asked,
                                                      color=paint))
    (holder or _NO_HOLDER).phase("rolling back" if state.frozen_at is None else "finishing")
    # The steps after the word on the one live line (decision A of the 2026-12-20 retest): the look
    # right before the freeze, then the freeze with the sequences and triggers, n fixed here, one
    # clock for both. A target frozen before this run only finishes: one step, no count.
    steps = Steps(2, ticks=live.ticks) if live is not None and state.frozen_at is None else None
    if live is not None:
        live.steps = steps

    # The look right before the freeze. A target frozen before this run is neither looked at again
    # nor frozen again, so these zeros are never compared with counts after a freeze.
    last = _Quick(None, 0, 0, 0)
    if state.frozen_at is None:
        # The checks above ran before the orphan scan, --verify and the terminal's questions, which
        # can take a long time: replication may have stopped, records may have been dead-lettered,
        # or a colleague may have started a resync since. Ask again now, and compare what was
        # found, not the labels --force accepted (D95): a lag accepted while DSQL was down accepts
        # no stop of replication, nor 1 dead letter 250, nor the resync running then another one.
        assert found.quick is not None, "an unfrozen target was checked"
        with _live(live, ("checking replication once more, before the freeze", "checking replication once more")):
            fresh = status_cmd.collect(cfg, db, config_label=config_label,
                                       **status_cmd.sentinel_inputs(services, cfg))
            recheck = Checklist()
            last = _quick_checks(cfg, db, fresh, recheck, resync=_resync_state(db, _now()), states=found.states)
        changed = _changed(found, last, recheck)
        if changed:
            _refuse_changed(found, changed)
            document = _document(cfg, options, report, found, state, config_label, clock() - started, refused=True)
            screen = _refused_screen(options, found, document, config_label, verbose=verbose, script=not asked)
            return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=verbose,
                         text=lambda paint: _refused_text(options, found, document, config_label, script=not asked,
                                                          color=paint))
        if steps is not None:
            steps.finished()
        # What the application starts with is the lag right before the freeze, not at the first
        # look: unknown (null) once replication has stopped. The report's lag block says the same.
        found.lag, found.writes = last.lag, last.application
        found.trust["rpo_seconds"] = found.trust["canary_lag_seconds"] = last.lag.get("canary_seconds")
        found.trust["last_application_change_at"] = last.application.get("last_change_at")

    document = _document(cfg, options, report, found, state, config_label, clock() - started)
    entry = cutback_log.start(db, cutback_log.APPLY, document)
    who = f"{_user()}@{services.identity.owner_id}"
    reason = options.reason or "rollback --apply" + (f" --force ({count(len(blockers), 'check')} overridden)"
                                                     if blockers else "")
    with _live(live, ("freezing replication, then the sequences and triggers",
                      "freezing, then the sequences and triggers")):
        state, froze = lease.freeze(db, who, reason)
        found.actions.append({"action": "freeze replication", "target": "_dfr_meta.lease", "ok": True,
                              "before": "not frozen" if froze else "already frozen",
                              "after": state.frozen_at.isoformat() if state.frozen_at else None,
                              "by": state.frozen_by, "reason": state.frozen_reason})
        if froze:
            _count_at_freeze(db, found, last)
        # Replication can no longer commit: plan again on data that does not change any more.
        found.generators = sequences.plan(db, catalogs.mappings, catalogs.target, catalogs.dsql,
                                          cfg.rollback.sequence_margin)
        # A database dfr did not make: each ALTER waits for its table's lock, and a trigger comes back
        # only as its own definer (NC-68); clone mode as before.
        found.actions += (sequences.apply(db, found.generators, lock_wait=True) if found.existing
                          else sequences.apply(db, found.generators))
        if not cfg.rollback.restore_triggers:
            for item in triggers.saved(db, pending_only=True):     # left saved: admin state drop still refuses
                found.actions.append({"action": "trigger for a DBA", "target": item.name, "ok": True,
                                      "note": " ".join(item.statement.split())})
            db.rollback()
        restored_all = ((triggers.restore(db, keep_definer=True) if found.existing else triggers.restore(db))
                        if cfg.rollback.restore_triggers else [])
    for restored in restored_all:
        if found.existing and not restored.restored and not restored.lock_wait and restored.statement:
            # Not created as its definer (1227, or the table changed): left saved and printed for the
            # owner, as with rollback.restore_triggers: false (NC-68).
            found.actions.append({"action": "trigger for a DBA", "target": restored.trigger, "ok": True,
                                  "note": " ".join(restored.statement.split()), "error": restored.error,
                                  "owner": found.existing})
            continue
        action = {"action": "restore trigger", "target": restored.trigger, "ok": restored.restored,
                  "before": restored.definer_before, "after": restored.definer_after}
        if restored.taken:
            action["taken"] = True
            action["note"] = (f"on {restored.table_key} already, not as dfr saved it: taken as "
                              f"{found.existing}'s owner's")
        if restored.error:
            action["error"] = restored.error
        if restored.definer_changed:
            action["note"] = _definer_note(restored.definer_before, restored.definer_after)
        found.actions.append(action)
    _were_recreated(found, restored_all)

    failed = [a for a in found.actions if not a.get("ok")]
    document = _document(cfg, options, report, found, state, config_label, clock() - started)
    if failed:
        cutback_log.update(db, entry, document, found.actions)
    else:
        cutback_log.finish(db, entry, document, found.actions)
    screen = _applied_screen(cfg, options, found, document, state, config_label, verbose=verbose)
    return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=verbose,
                 text=lambda paint: _applied_text(cfg, options, found, document, state, config_label, color=paint))


def _changed(found: _Findings, last: _Quick, recheck: Checklist) -> list[Check]:
    """The checks of ``last`` (its items in ``recheck``) that are worse than the look the screen
    showed (``found.quick``; D95): the writes check named when each look passed on its own, the
    resync started since, and the dead letters purged since (D19: their count went down)."""
    assert found.quick is not None, "an unfrozen target was checked"
    worse = last.worse_than(found.quick)
    if "writes" in worse and not any(c.label == "writes" for c in recheck.failures):
        recheck.items.append(_wrote_since(last, found.quick))     # each look passed on its own
    if "resync" in worse:
        recheck.items.append(_resync_since(last, found.quick))
    purged = _purged_since(last, found.quick) if "purge" in worse else None
    if purged is not None:
        recheck.items.append(purged)
    return [c for c in recheck.failures if c.label in worse or c is purged]


def _purged_since(last: _Quick, first: _Quick) -> Check:
    """The dead letters check right before the freeze when pending dead letters were purged
    since the first look (``_Quick.purged_since``): how many, by whom and when. Their tables are
    not verified since; the next look's verified check names them, with the verify to run."""
    since = last.purged_entries_since(first)
    newest = dlq_purge.latest(since)
    assert newest is not None, "a purge since the first look"
    number = sum(p.count for p in since)
    several = len({(p.at, p.by) for p in since}) > 1
    return Check("fail", "dead letters", f"{count(number, 'dead letter')} purged unapplied since the checks: "
                 f"{'the last ' if several else ''}by {newest.by} at {_moment(newest.at)}",
                 short=f"{count(number, 'dead letter')} purged unapplied since the checks")


def _refuse_changed(found: _Findings, changed: Sequence[Check]) -> None:
    """The checks that got worse, for the refusal's screen: "now:" in place of "changed while
    rollback was checking:", which the verdict says (the 2026-12-07 output review, finding F4)."""
    found.changed = [dataclasses.replace(check, detail=f"now: {check.detail}") for check in changed]
    for check in found.changed:
        _add_next_to_its_check(found.checks, check)


def _live(live: Optional[LiveLine], what: Union[str, Sequence[str]]) -> Any:
    """The live line saying ``what``, for a ``with`` block (finding F6); nothing without one.
    ``what`` may be its forms, longest first: with the count after the word (``(1 of 2 done)``)
    and a lock wait's minutes, the long one no longer fits 76 cells, and a shorter form is taken
    before the words are cut (``live_line.line_text``, decision A of 2026-12-20)."""
    if live is None:
        return contextlib.nullcontext()
    live.what, live.safe = what, False      # after the word: no "safe to Ctrl-C" (G10-04)
    return live


def _count_at_freeze(db: TargetDb, found: _Findings, last: _Quick) -> None:
    """The counts the application starts with (nothing changes after the freeze), in the trust
    report; and what grew since the look right before the freeze, also of a count --force
    accepted, as a look whose remedy is the records' review (``REVIEW_NOTE``)."""
    final, transactions = _final_counts(db)
    found.actions.append({"action": "count after freeze", "target": "_dfr_meta", "ok": True, **final,
                          "note": _at_freeze(final)})
    trust_report = found.trust
    trust_report["holds"], trust_report["dlq_pending"] = final["holds"], final["dead_letters"]
    trust_report["transactions"].update({kind: transactions.get(kind, 0)
                                         for kind in ("complete", "open", "incomplete")})
    late = (("holds", final["holds"], last.holds), ("dead letters", final["dead_letters"], last.dead_letters),
            ("transactions", final["incomplete_transactions"], last.incomplete))
    for label, now_n, before in late:
        if now_n > before:
            found.checks.add("warn", label, f"{now_n - before:,} appeared between the last check and the freeze"
                             + (f" ({now_n:,} in all)" if before else ""), REVIEW_NOTE,
                             commands=(dfr("status", "--verbose"),))


def _at_freeze(final: Mapping[str, int]) -> str:
    """``2 held · 1 dead letter · 1 incomplete transaction``, the words dfr status gives the
    same counts ("Left at the freeze")."""
    return (f"{final['holds']:,} held · {count(final['dead_letters'], 'dead letter')} · "
            f"{count(final['incomplete_transactions'], 'incomplete transaction')}")


def _were_recreated(found: _Findings, restored: Sequence[Any]) -> None:
    """The plan's "will be re-created as <account>" look, once --apply re-created them: said in
    the past, with the half of its remedy that still holds (setting rollback.restore_triggers to
    false changes nothing any more; the 2026-12-07 output review, finding F5). ``restored``:
    every restore step. When some did not come back, it names them all: they are re-created so
    when the rollback finishes; it named none of them (the review of the K6 patch). None came
    back: the look stays as planned, which still holds for the finish."""
    if found.existing:
        _were_created_as_definers(found, restored)
        return
    changed = [r for r in restored if r.restored and r.definer_changed]
    if found.definer_check is None or found.definer_check not in found.checks.items or not changed:
        return
    me, k = found.account or "the rollback account", len(changed)
    account = me.replace("`", "").replace("'", "")
    waiting = [r.trigger for r in restored if not r.restored and r.definer_before
               and r.definer_before.replace("`", "").replace("'", "") != account]
    example = changed[0].definer_before
    yet = (f"; {and_more(waiting, 5)} {_be(len(waiting))} not re-created yet (the failed "
           f"{'step' if len(waiting) == 1 else 'steps'} above)" if waiting else "")
    check = Check("warn", "triggers", f"{count(k, 'trigger')} {'was' if k == 1 else 'were'} re-created as {me}, not "
                  f"as {_their(k)} definer ({'' if k == 1 else 'e.g. '}{example}): {_their(k)} "
                  f"{'body runs' if k == 1 else 'bodies run'} with {me}'s privileges{yet}",
                  f"before the application writes, grant {me} only what the trigger "
                  f"{'body needs' if k == 1 else 'bodies need'}, or have a DBA create {_them(k)} again as "
                  f"{_their(k)} definer")
    found.checks.items[found.checks.items.index(found.definer_check)] = check
    found.definer_check = check


def _were_created_as_definers(found: _Findings, restored: Sequence[Any]) -> None:
    """A database dfr did not make: the plan's "will be created again only as their definers",
    once --apply ran, in the past (F-UX-19): how many came back as their definers, and how many
    were printed for its owner (below). None ran (a step failed first): the look stays."""
    if found.definer_check is None or found.definer_check not in found.checks.items or not restored:
        return
    back = sum(1 for r in restored if r.restored and not r.taken)      # one there already is the owner's
    printed = sum(1 for r in restored if not r.restored and not r.lock_wait and r.statement)
    parts = [f"{count(back, 'trigger')} {'was' if back == 1 else 'were'} created again as "
             f"{'its definer' if back == 1 else 'their definers'}"] if back else []
    if printed:
        parts.append(f"{count(printed, 'statement')} {'was' if printed == 1 else 'were'} printed for "
                     f"{found.existing}'s owner (below)")
    if not parts:
        return
    check = Check("warn", "triggers", "; ".join(parts))
    found.checks.items[found.checks.items.index(found.definer_check)] = check
    found.definer_check = check


def _add_next_to_its_check(checks: Checklist, check: Check) -> None:
    """Below the first look's line of the same check: a count accepted with --force that grew has
    the same remedy, which is then printed once under both lines."""
    same = [i for i, item in enumerate(checks.items) if item.label == check.label]
    checks.items.insert(same[-1] + 1 if same else len(checks.items), check)


def _definer_note(before: Optional[str], after: Optional[str]) -> str:
    """The DEFINER note of a restored trigger: ``_action_lines`` recognises it by this text."""
    return f"DEFINER changed from {before} to {after}; the trigger now runs with the rollback account's privileges"


def _final_counts(db: TargetDb) -> tuple[dict[str, int], dict[str, int]]:
    """The counts for the action line, and the transaction ledger's counts for the trust report."""
    holds, _ = hold.count(db)
    pending = dlq.pending_count(db)
    counts = ledger.counts(db)
    db.rollback()
    return {"holds": holds, "dead_letters": pending, "incomplete_transactions": counts.get("incomplete", 0)}, counts


def _user() -> str:
    try:
        return getpass.getuser()
    except Exception:  # noqa: BLE001 - no user name in some containers
        return "unknown"


# --------------------------------------------------------------------------- the terminal (D36)


def _ask(cfg: ReplicatorConfig, db: TargetDb, services: Services, options: CutbackOptions, state: lease.LeaseState,
         report: Any, catalogs: CatalogState, found: _Findings, config_label: str, out: TextIO, stdin: TextIO,
         color: bool, started: float, clock: Callable[[], float], verbose: bool, *,
         live: Optional[LiveLine] = None, flags: bool = False, holder: Any = None,
         sleep: Callable[[float], None] = time.sleep) -> int:
    """``dfr rollback`` in a terminal (G10-05, G10-06; decision 3 of 2026-12-18): the preview (what
    changes, where, the ``!`` rows to see and the ``✗`` rows force would accept), the reason, then
    one confirm word: ``rollback`` when the checks pass, ``force`` while a ✗ check fails. A
    question not answered with its word cancels it (G10-07) with the dry run's exit code, and
    next: is to run it again. A reason is asked once more after an empty line.

    ``--wait`` (D12): when a failed check is one time alone does not heal, it is refused before
    any question (exit 1); otherwise it checks again until they pass, something gets worse (the
    D95 refusal) or the time is up (``_wait``), then asks. ``holder``: the rollback lock's, whose
    row says the phase (``at its questions``, ``waiting for the checks``).

    ``flags``: ``rollback --apply`` in a terminal (rank 9 of the 2026-12-09 CLI benchmark): the same
    preview, then only the word; ``--reason`` is the reason, and with ``--force`` the word is
    ``force``. A check that fails without ``--force`` ends on the refusal ``--apply`` gives
    without a terminal: the flag form stays explicit.

    A check ``--force`` does not accept (another cluster) ends it on its refusal, before any
    question."""
    document = _document(cfg, options, report, found, state, config_label, clock() - started)
    if found.not_accepted or (flags and found.checks.failures and not options.force):
        refused = _document(cfg, options, report, found, state, config_label, clock() - started,
                            refused=not found.not_accepted)
        screen = _refused_screen(options, found, refused, config_label, verbose=verbose, script=False)
        _emit(out, lambda paint: _refused_text(options, found, refused, config_label, script=False, color=paint),
              verbose=verbose, color=color)
        return screen.exit_code
    holder = holder or _NO_HOLDER
    # The preview, then one blank line before the first question (V2-04).
    _emit(out, lambda paint: _preview_text(found, document, config_label, color=paint), verbose=verbose,
          color=color, end="\n\n")
    if options.wait is not None and _unhealing(found):
        return _not_waiting(found, out, color, options)
    holder.phase("at its questions")
    if options.wait is not None and found.checks.failures:
        holder.phase("waiting for the checks")
        ended = _wait(cfg, db, services, options, state, report, found, config_label, out, color, started, clock,
                      verbose, live=live, sleep=sleep)
        if ended is not None:
            return ended
        holder.phase("at its questions")
    failures = found.checks.failures
    code = ExitCode.RUNTIME_ERROR if failures else ExitCode.OK
    again = (_typed_command(options),) if flags else (dfr("rollback"),)
    prompt.run_again(again)                 # a Ctrl-C at a question offers the same (main)
    if flags:
        reason: Optional[str] = options.reason
    else:
        reason, answer = _reason(stdin, out, color=color)
        if reason is None:
            prompt.say_cancelled(out, "a reason", answer, again=again, color=color)
            activity.note("declined at the prompt")
            return code
    word, question = ("force", FORCE_QUESTION) if failures else ("rollback", ROLLBACK_QUESTION)
    answer = prompt.ask_for(question, [word], stdin=stdin, out=out, color=color)
    if answer.word != word:
        prompt.say_cancelled(out, word, answer, again=again, color=color)
        activity.note("declined at the prompt")
        return code
    applying = dataclasses.replace(options, mode="apply", force=options.force or bool(failures), reason=reason)
    return _apply(cfg, db, services, catalogs, found, applying, state, report, config_label, out, False, color,
                  started, clock, verbose, live=live, asked=True, holder=holder)


def _reason(stdin: TextIO, out: TextIO, *, color: bool) -> tuple[Optional[str], prompt.Answer]:
    """The reason (G10-05), a free line the rollback records with itself (never the log): asked
    once more after an empty line (a stray Enter after a paste), then None with what came."""
    answer = prompt.Answer(None)
    for _ in range(REASON_ATTEMPTS):
        answer = prompt.ask_for(REASON_QUESTION, (), stdin=stdin, out=out, color=color)
        if answer.text is None:
            break
        if answer.text:
            return answer.text, answer
    return None, answer


NOT_WAITING_NOTE = "fix it, then wait again"


def _unhealing(found: _Findings) -> list[Check]:
    """The failed checks time alone does not heal (D10): every failure but the quick checks' that
    ``_Quick.heals`` names (the writes while the replicator applies them, the lag while replication
    is on and the canary measured or not in yet)."""
    heals = found.quick.heals if found.quick is not None else frozenset()
    return [check for check in found.checks.failures if check.label not in heals]


def _gist(check: Check) -> str:
    """A failed check's text in a few words, for a line about it: ``2 records were not applied``,
    ``last application change applied at 14:36 UTC``, ``replication is not running``."""
    detail = check.detail.splitlines()[0] if check.detail else ""
    for opening in ("the application still writes to DSQL: ", "now: "):
        if detail.startswith(opening):
            detail = detail[len(opening):].split(", ")[0].split("; ")[0]
            break
    else:
        detail = detail.split(": ")[0].split("; ")[0][:120]
    return _AGO.sub("", detail)


# ``(16s ago)`` after a time in a gist: the line it goes into puts it in parentheses already.
_AGO = re.compile(r" \([^()]*\bago\)")


def _checks_named(checks: Sequence[Check]) -> tuple[str, bool]:
    """``the dead letters check`` or ``the holds and dead letters checks``, and whether many."""
    labels = list(dict.fromkeys(check.label for check in checks))
    if len(labels) == 1:
        return f"the {labels[0]} check", False
    return f"the {', '.join(labels[:-1])} and {labels[-1]} checks", True


def _not_waiting(found: _Findings, out: TextIO, color: bool, options: CutbackOptions) -> int:
    """``--wait`` with a failure that waiting does not heal (D12): refused before any question,
    nothing changed, exit 1; the rows say which, next: the same ``--wait`` once it is fixed (it
    shows the preview, then asks): not the dry run, a rehearsal it records."""
    stuck = _unhealing(found)
    named, many = _checks_named(stuck)
    does = "do" if many else "does"
    again = _again(options) or dfr("rollback")

    def build(paint: bool) -> _Text:
        first = state_line("refused", [f"{named} {does} not pass by waiting ({_gist(stuck[0])})",
                                       f"{named} {does} not pass by waiting"], color=paint)
        fails, _ = _screen_rows(stuck)
        rows = _row_lines(fails, color=paint)
        following = next_block(NOT_WAITING_NOTE if len(stuck) == 1 else "fix them, then wait again", again,
                               color=paint)
        text = skeleton(first, rows, following)
        return _Text(text, text)

    _emit(out, build, verbose=False, color=color)
    activity.note("not waiting")
    return ExitCode.RUNTIME_ERROR


def wait_text(seconds: float) -> str:
    """``5m``, ``90s``: a ``--wait`` (or ``--timeout``) value as it can be typed again."""
    whole = int(seconds)
    return f"{whole // 60}m" if whole % 60 == 0 else f"{whole}s"


def _again(options: CutbackOptions) -> Optional[Command]:
    """The command a check gives to check again: ``dfr rollback --wait 5m`` in a ``--wait`` run (the
    form typed, B-UX-17 of batch B's review), else None (``dfr rollback``)."""
    return dfr("rollback", "--wait", wait_text(options.wait)) if options.wait is not None else None


def _replace_quick(found: _Findings, last: _Quick, recheck: Checklist) -> None:
    """The quick checks' items of the screen, and what ``--apply``'s re-check compares with, made
    the wait's last look's (D12): the re-check right before the freeze compares with what was
    shown last."""
    items = found.checks.items
    at = next((n for n, check in enumerate(items) if check.label in _QUICK_LABELS), len(items))
    kept = [check for check in items if check.label not in _QUICK_LABELS]
    found.checks.items = kept[:at] + list(recheck.items) + kept[at:]
    found.quick, found.lag, found.writes = last, last.lag, last.application


def _wait(cfg: ReplicatorConfig, db: TargetDb, services: Services, options: CutbackOptions, state: lease.LeaseState,
          report: Any, found: _Findings, config_label: str, out: TextIO, color: bool, started: float,
          clock: Callable[[], float], verbose: bool, *, live: Optional[LiveLine],
          sleep: Callable[[float], None]) -> Optional[int]:
    """``rollback --wait`` (D12): every failure heals by itself (``_unhealing`` is empty). The quick
    checks again every ``WAIT_EVERY`` seconds, as the re-check before the freeze runs them, on a
    live line that counts down (STYLE rules 7 and 33), until

    - they all pass: ``the checks again at 14:35 UTC, after 3m 40s of waiting: every one passes``
      and their rows;
    - one gets worse than the screen showed (``_Quick.worse_than``): the D95 refusal, exit 1;
    - one fails in a way waiting does not heal any more (replication stopped is worse; a canary
      write that fails is not): ``the wait ended after 1m 10s: ...``;
    - the time is up: ``the wait ended after 5m: the writes check still fails (...)``.

    None to go on to the same questions with the last look's items (``_replace_quick``): nothing
    is accepted for the person; else the exit code."""
    assert found.quick is not None and options.wait is not None, "a wait over checks that ran"
    began = clock()
    deadline = began + options.wait
    failing = {check.label for check in found.checks.failures}
    # What it waits for, as the checks are named (STYLE rule 33): "the writes check", "the lag and
    # writes checks"; the checks wait for, not the writes themselves.
    waited = [label for label in _QUICK_LABELS if label in failing] or ["quick"]
    names = f"the {waited[0]} check" if len(waited) == 1 else f"the {' and '.join(waited)} checks"
    seen = [found.quick]

    def line() -> tuple[str, ...]:
        # Longest first (LiveLine fits the first that holds in 76 cells): the pass's time goes
        # before the Ctrl-C hint is cut (B-UX-10 of batch B's review: '·' takes 2 cells on an
        # ambiguous-wide terminal, and the hint was cut in its middle).
        left = f" · {format_duration(max(deadline - clock(), 0.0))} left · Ctrl-C stops"
        if seen[0].pass_at is None:
            return (f"waiting for {names}{left}",)
        at = when(seen[0].pass_at, _now(), ago=False)
        return (f"waiting for {names} (about {at}){left}", f"waiting for {names} (~{at}){left}",
                f"waiting for {names}{left}")

    outcome, recheck, last = "timeout", None, found.quick
    waiting = (LiveLine(live.stream, enabled=live.enabled, color=live.color, form=line) if live is not None
               else contextlib.nullcontext())
    with waiting:
        while True:
            left = deadline - clock()
            if left <= 0:
                break
            sleep(min(WAIT_EVERY, left))
            fresh = status_cmd.collect(cfg, db, config_label=config_label, **status_cmd.sentinel_inputs(services, cfg))
            recheck = Checklist()
            last = _quick_checks(cfg, db, fresh, recheck, resync=_resync_state(db, _now()), states=found.states,
                                 again=_again(options))
            seen[0] = last
            changed = _changed(found, last, recheck)
            if changed:
                _refuse_changed(found, changed)
                document = _document(cfg, options, report, found, state, config_label, clock() - started,
                                     refused=True)
                screen = _refused_screen(options, found, document, config_label, verbose=verbose, script=False,
                                         waited=True)
                _emit(out, lambda paint: _refused_text(options, found, document, config_label, script=False,
                                                       waited=True, color=paint), verbose=verbose, color=color)
                activity.note("refused after the wait")
                return screen.exit_code
            if not recheck.failures:
                outcome = "passed"
                break
            if any(check.label not in last.heals for check in recheck.failures):
                outcome = "stuck"
                break
    waited = clock() - began
    if recheck is None:                         # no look: the wait was shorter than one pause
        recheck = Checklist([check for check in found.checks.items if check.label in _QUICK_LABELS])
    else:
        _replace_quick(found, last, recheck)
    still = recheck.failures
    if outcome == "passed":
        headline = (f"the checks again at {when(_now(), _now(), ago=False)}, after {format_duration(waited)} of "
                    "waiting: every one passes")
        rows = list(recheck.items)
    else:
        if outcome == "stuck":
            stuck = [check for check in still if check.label not in last.heals]
            named, many = _checks_named(stuck)
            headline = (f"the wait ended after {format_duration(waited)}: {named} no longer "
                        f"{'pass' if many else 'passes'} by waiting ({_gist(stuck[0])})")
        else:
            named, many = _checks_named(still) if still else (names, False)
            headline = (f"the wait ended after {format_duration(options.wait)}: {named} still "
                        f"{'fail' if many else 'fails'}" + (f" ({_gist(still[0])})" if still else ""))
        rows = list(still)
    def build(paint: bool) -> _Text:
        fails, _ = _screen_rows([check for check in rows if check.state == "fail"])
        lines = [*prose_lines(headline, indent=0, hang=0, width=WIDTH), *_row_lines(fails, color=paint)]
        full = render_text(Report("rollback", config_label, checks=rows, verdict=headline, verbose_option=False),
                           verbose=True, title=False, show_next=False, more=False, color=paint)
        return _Text("\n".join(lines), full)

    _emit(out, build, verbose=verbose, color=color, end="\n\n")
    return None


def _finish(cfg: ReplicatorConfig, db: TargetDb, services: Services, options: CutbackOptions,
            state: lease.LeaseState, report: Any, catalogs: CatalogState, found: _Findings, config_label: str,
            out: TextIO, stdin: TextIO, color: bool, started: float, clock: Callable[[], float],
            verbose: bool, *, live: Optional[LiveLine] = None, holder: Any = None) -> int:
    """``dfr rollback`` in a terminal on a frozen target (§7.4), and ``rollback --apply`` there: the
    rollback that froze it when it finished, nothing asked; otherwise what is left, then ``Type
    rollback to finish the rollback of <target>``. The word finishes it as ``--apply`` would, with
    ``--reason``, else the reason the unfinished rollback recorded; anything else changes nothing,
    with the dry run's exit code."""
    document = _document(cfg, options, report, found, state, config_label, clock() - started)
    screen = _frozen_screen(found, document, config_label, verbose=verbose, dry_run=False)
    applied = found.applied
    if applied is not None and applied.finished_at is not None:
        _emit(out, lambda paint: _frozen_text(found, document, config_label, dry_run=False, color=paint),
              verbose=verbose, color=color)
        return screen.exit_code
    _emit(out, lambda paint: _frozen_text(found, document, config_label, dry_run=False, color=paint),
          verbose=verbose, color=color, end="\n\n")
    (holder or _NO_HOLDER).phase("at its questions")
    again = (dfr("rollback"),)
    prompt.run_again(again)
    answer = prompt.ask_for(FINISH_QUESTION, ["rollback"], stdin=stdin, out=out, color=color)
    if answer.word != "rollback":
        prompt.say_cancelled(out, "rollback", answer, again=again, color=color)
        activity.note("declined at the prompt")
        return screen.exit_code
    recorded = applied.report if applied is not None and isinstance(applied.report, dict) else {}
    reason = options.reason or recorded.get("reason") or _frozen_reason(recorded) or "finish the rollback"
    applying = dataclasses.replace(options, mode="apply", reason=str(reason))
    return _apply(cfg, db, services, catalogs, found, applying, state, report, config_label, out, False, color,
                  started, clock, verbose, live=live, asked=True, holder=holder)


# --------------------------------------------------------------------------- output


# A check's label in the --json document where the screen's differs: the screen says "settings",
# which fits the label column (finding F23), and the document keeps the label scripts read (the
# review of the K6 patch: --json keeps its values).
_JSON_LABELS = {"settings": "global settings"}


def _json_label(label: str) -> str:
    return _JSON_LABELS.get(label, label)


def _check_json(check: Check) -> dict[str, Any]:
    return {"state": check.state, "label": _json_label(check.label), "detail": check.detail, "action": check.action,
            "commands": [shown(c.text) for c in check.commands]}


def _document(cfg: ReplicatorConfig, options: CutbackOptions, report: Any, found: _Findings, state: lease.LeaseState,
              config_label: str, seconds: float, refused: bool = False) -> dict[str, Any]:
    failures = found.checks.failures
    resync = resync_run.status_block(found.resync) if found.resync is not None else None
    return {
        "schema_version": SCHEMA_VERSION,
        "replicator_version": __version__,
        "config": config_label,
        "mode": options.mode,
        "engine": cfg.target.engine,
        "forced": bool(options.force and failures),
        "refused": refused,
        # Refused with --force: a check got worse right before the freeze, which --force does not accept.
        "would_apply": not refused and not found.not_accepted and (not failures or options.force),
        "frozen_at": state.frozen_at.isoformat() if state.frozen_at else None,
        "verdict": {"state": report.assessment.verdict.value,
                    "reasons": [{"code": r.code, "verdict": r.verdict.value, "message": r.message}
                                for r in report.assessment.reasons]},
        "lag": found.lag,
        "writes": found.writes,
        "checks": [_check_json(c) for c in found.checks.items],
        "blockers": [_check_json(c) for c in failures],
        "orphans": [s.as_json() for s in found.orphans],
        "sequences": [g.as_json() for g in found.generators],
        "triggers": [t.as_json() for t in found.trigger_checks],
        "trust": found.trust,
        "verify": found.verify,
        "actions": found.actions,
        "duration_seconds": round(seconds, 3),
        "target_identity": found.identity,
        "resync": resync,
        # Who ran it and why (F81): a frozen target's screen names them from the apply row.
        "reason": options.reason,
        "by": activity.who(),
        # A dry run given --set (the review of the safety batch, W13): the values it was judged
        # with, for this run only; the key is there only then.
        **({"overrides": list(options.overrides)} if options.overrides else {}),
        # The commands in progress a dry run found, as status's document has them (D8, B-C2).
        **({"in_progress": list(found.in_progress)} if found.in_progress else {}),
    }


def _show(out: TextIO, screen: Report, document: dict[str, Any], *, options: CutbackOptions, as_json: bool,
          color: bool, verbose: bool, text: Optional[Callable[[bool], _Text]] = None) -> int:
    """``screen`` as --json's document (unchanged, the Report builders'), or ``text``'s short screen
    with its full rendering in the record (``_emit``)."""
    if as_json:
        rendered = render_json(screen)
        extra = {key: rendered[key] for key in ("generated_at", "replicator_build", "command", "exit_code", "ok")}
        # The checks --force accepted are items too, shown in a section of their own (F20). The
        # screen's heading says they were accepted; each item of the document says it itself, as
        # before that section (the review of the K6 patch).
        accepted = render_json(dataclasses.replace(screen, checks=list(screen.data.get("accepted_json") or [])))
        items = [{**item, "label": _json_label(item["label"])} for item in rendered["items"] + accepted["items"]]
        following = rendered["next"]
        alternative = screen.data.get("or_next")
        if alternative:
            # The text's "Or," block (S4, finding F3), which a script that typed --apply needs as well:
            # the document's next names both ways, the confirmed one last.
            note, commands = alternative
            following = render_json(dataclasses.replace(screen, next_note=f"{screen.next_note}; or {note}",
                                                        next=(*screen.next, *commands)))["next"]
        extra.update(summary=rendered["verdict"], items=_on_apply(document, items, mark="mark"), next=following)
        _on_apply(document, document["checks"], mark="state")
        if "then" in rendered:
            extra["then"] = rendered["then"]
        out.write(json.dumps({**document, **extra}, indent=2, default=str) + "\n")
    elif text is not None:
        _emit(out, text, verbose=verbose, color=color)
    else:
        out.write(_render(screen, verbose=verbose, color=color) + "\n")
    return screen.exit_code


def _render(screen: Report, *, verbose: bool, color: bool, show_next: bool = True, more: bool = True,
            preview: bool = False) -> str:
    """The screen as text. With --verbose the trust report's facts are in its section, under its
    table and before the plan (``_sections``): ``render_text`` put them last, after a blank line
    and with no heading (the 2026-12-07 output review, finding F14); without, they count for the
    More line as before. ``data["text_tail"]``: lines for the text alone, after ``next:`` and
    before More (a dry run's next step, finding F10; the refusal's "Or," block, F3). The dry run's
    JSON ``next`` stays empty; the refusal's names the "Or," command too (``_show``). The tail's
    blocks are blocks to copy as ``next:``'s are (``output.section_lines``: its lines are kept
    plain, then painted with ``color``), and one blank line goes before the screen's first
    ``next:`` (``output.apart``)."""
    text = render_text(screen, verbose=verbose, color=color, facts=not verbose, show_next=show_next, more=more,
                       preview=preview)
    tail = list(screen.data.get("text_tail") or []) if show_next else []
    if not tail:
        return text
    lines = text.split("\n")
    at = len(lines) - 1 if plain(lines[-1]).startswith("More: ") else len(lines)
    # More: is a section of its own (V2-04): the tail goes before its blank line, which stays
    # between them, also after the "Or," line, which is no command line apart() would part.
    if at < len(lines) and at > 0 and not lines[at - 1].strip():
        at -= 1
    tail = section_lines(tail, color=color, labels=("next:", "then:", "Or,"))
    more = lines[at:]
    if more and more[0].strip():
        more = ["", *more]
    return "\n".join(apart(lines[:at] + tail + more))


def _on_apply(document: Mapping[str, Any], items: list[dict[str, Any]], *, mark: str) -> list[dict[str, Any]]:
    """In a dry run's document, the writes look (D41) says what it is for ``--apply`` and the
    terminal's rollback: ``"on_apply": "fail"`` (S44). ``mark``: the key of an item's state."""
    if document.get("mode") == "dry-run":
        for item in items:
            if item.get("label") == "writes" and item.get(mark) == "warn":
                item["on_apply"] = "fail"
    return items


def _count(n: int, one: str, many: str) -> str:
    return f"{n} {one if n == 1 else many}"


def _moment(value: datetime, now: Optional[datetime] = None) -> str:
    """``13:58 UTC`` today, ``2026-12-01 13:58 UTC`` another day (``output.when``, STYLE rule 4)."""
    return when(value, now or _now(), ago=False)


def _one_remedy(items: Sequence[Check]) -> list[Check]:
    """The items in their order, except that within one label (one item after another) those with
    the same remedy move up to the first of them; a remedy shared by items one after another is
    printed once, under the last of them: two global settings, two FKs of one table, records that
    arrived before the freeze."""
    grouped: list[Check] = []
    for _, run in groupby(items, key=lambda item: item.label):
        first: dict[Any, int] = {}
        keyed = []
        for position, item in enumerate(run):
            remedy = (item.action, item.commands) if item.action or item.commands else None
            anchor = first.setdefault(remedy, position) if remedy else position
            keyed.append((anchor, position, item))
        grouped += [item for _, _, item in sorted(keyed, key=lambda k: k[:2])]
    ordered: list[Check] = []
    for number, item in enumerate(grouped):
        following = grouped[number + 1] if number + 1 < len(grouped) else None
        if (item.action or item.commands) and following is not None \
                and (following.action, following.commands) == (item.action, item.commands):
            item = dataclasses.replace(item, action=None, commands=())
        ordered.append(item)
    return ordered


def _counter(kind: str) -> str:
    """What a generator is called on a screen: ``AUTO_INCREMENT`` (MySQL), ``the sequence``."""
    return "AUTO_INCREMENT" if kind == "auto_increment" else "the sequence"


def _left(found: _Findings) -> int:
    """The steps a frozen target's rollback has left: each change of a sequence or AUTO_INCREMENT,
    each trigger, and recording the rollback as finished (finding F17)."""
    return sum(1 for g in found.generators if g.needed) + len(found.trigger_checks) + 1


def _plan_lines(found: _Findings, frozen: bool) -> list[str]:
    """What --apply does, in order: no step 0 (D48); on a frozen target, only what is left, ending
    with the record of the finish: "nothing to change" was the only line left of a rollback
    "not finished" (finding F17). One bullet for every step, the counter written one way, and the
    margin's value (finding F26)."""
    lines: list[str] = []
    if not frozen:
        lines.append(f"· first, freeze replication: the replicator stops (exit code 4) and {found.target} belongs "
                     "to the application")
    for g in (g for g in found.generators if g.needed):
        margin = f" {g.new_value - g.max_value:,}" if g.new_value is not None and g.max_value is not None else ""
        lines.append(f"· advance {_counter(g.kind)} of {g.label}: next {g.next_value:,} → {g.new_next:,} "
                     f"(max {g.max_value:,} + margin{margin})")
    unchanged = [g for g in found.generators if not g.needed and not g.note]
    if unchanged:
        kinds = {g.kind for g in unchanged}
        noun = ("AUTO_INCREMENT counter" if kinds == {"auto_increment"} else "sequence" if kinds == {"sequence"}
                else "sequence or AUTO_INCREMENT counter")
        plural = "sequences and AUTO_INCREMENT counters" if len(kinds) > 1 else None
        lines.append(f"· {count(len(unchanged), noun, plural)} already above the max: unchanged")
    for t in found.trigger_checks:
        if found.restore_triggers and found.existing:
            # Only as its own definer on a database dfr did not make (NC-68; F-UX-04).
            lines.append(f"· restore trigger {t.trigger} on {t.table_key}"
                         + (f" as its definer {t.definer} (if the rollback account may not, its statement is printed"
                            f" for {found.existing}'s owner)" if t.definer else ""))
        elif found.restore_triggers:
            lines.append(f"· restore trigger {t.trigger} on {t.table_key}" + _definer_words(found, t))
        else:
            lines.append(f"· print the statement of trigger {t.trigger} on {t.table_key} for "
                         + (f"{found.existing}'s owner" if found.existing else "a DBA"))
    nothing = len(lines) == (0 if frozen else 1)
    if frozen:
        lines.append("· record the rollback as finished"
                     + (" (nothing to change in the target's sequences or triggers)" if nothing else ""))
    elif nothing:
        lines.append("· nothing to change in the target's sequences or triggers")
    return [wrapped for line in lines for wrapped in prose_lines(line, indent=2, hang=4, width=WIDTH)]


def _definer_words(found: _Findings, check: integrity.TriggerCheck) -> str:
    """The plan's parenthesis of a restored trigger (G10-09): ``(DEFINER x, the rollback account:
    unchanged)`` when x is the account the rollback runs as, ``(DEFINER x becomes y)`` for another
    one; ``(DEFINER x becomes the rollback account)`` when the account was not read."""
    if not check.definer:
        return ""
    if found.me is None:
        return f" (DEFINER {check.definer} becomes the rollback account)"
    if check.trigger not in found.other_definers:
        return f" (DEFINER {check.definer}, the rollback account: unchanged)"
    return f" (DEFINER {check.definer} becomes {found.me})"


def _last_change(trust_report: Mapping[str, Any], now: Optional[datetime]) -> Optional[str]:
    """``the last application change applied at <time>``: what the lag does not show, the newest
    application change the replicator applied (its status document)."""
    last = trust_report.get("last_application_change_at")
    if not last:
        return None
    return f"the last application change applied at {when(datetime.fromisoformat(last), now or _now())}"


def _matched_since(accepted: list[str], tables: list[dict[str, Any]], baseline: dict[str, Any]) -> int:
    """How many tables accepted with a row-count difference verification has matched since: they
    stay listed as not verified by init (12-8), but the row-level proof may have come since."""
    checked = baseline.get("checked_at")
    since = datetime.fromisoformat(checked) if checked else None
    return sum(1 for t in tables if t["table"] in accepted and t["last_verified_at"] and not t["mismatching"]
               and (since is None or datetime.fromisoformat(t["last_verified_at"]) >= since))


def _trust_facts(trust_report: Mapping[str, Any], now: Optional[datetime], *, table: bool = False) -> list[Fact]:
    """The trust report's facts (--verbose, D34): transactions, what was not applied, the DSQL
    changes at risk, the record balance, the baseline, what is not replicated and the warnings
    of what is. In a reader's words (the 2026-12-07 output review, finding F14): holds were filed
    under "dead letters", "RPO" was never explained, "infeasible" and "unmapped-new" are the
    mapping's names, "replicated with" read as a cut-off label. ``table``: the trust table is
    above, so the warnings point at its column. The JSON keys stay as they are."""
    if not trust_report:
        return []
    tx = trust_report["transactions"]
    lag = trust_report.get("rpo_seconds")
    balance = trust_report["record_balance"]
    counted = f"{tx['complete']:,} complete · {tx['open']:,} open · {tx['incomplete']:,} incomplete"
    last = _last_change(trust_report, now)
    risk = f"up to {lag:.1f}s of DSQL changes (canary lag)" if lag is not None else "not measured (no canary lag)"
    facts = [Fact("transactions", counted
                  + (" (no completeness evidence for older records)" if tx.get("untracked_records") else "")),
             Fact("not applied", f"{count(trust_report['dlq_pending'], 'dead letter')} · "
                                 f"{trust_report['holds']:,} held"),
             Fact("at risk", risk + (f"; {last}" if last else "")),
             Fact("record balance", "ok" if balance.get("ok") else "unknown" if balance.get("ok") is None
                  else f"off by {balance.get('difference')}")]
    baseline = trust_report.get("baseline")
    if baseline is None:
        facts.append(Fact("baseline", "not checked by init (snapshot mode or an older version)"))
    elif baseline.get("accepted_mismatch"):
        accepted = baseline["accepted_mismatch"]
        every = _every(accepted)
        facts.append(Fact("baseline", f"not verified for {count(len(accepted), 'table')} accepted with different row "
                          f"counts: {every.cut}; matched by verification since: "
                          f"{_matched_since(accepted, trust_report['tables'], baseline)} of {len(accepted)}",
                          whole=(every,)))
    else:
        tables = baseline.get("tables")
        facts.append(Fact("baseline", "row counts matched" + (f" in {count(tables, 'table')}" if isinstance(tables, int)
                                                               else "") + " at first init"))
    skipped = trust_report.get("not_replicated") or {}
    if skipped:
        facts.append(Fact("not replicated", "; ".join(f"{_NOT_REPLICATED.get(k, k)}: {_cut(v, 5)}"
                                                      for k, v in skipped.items())))
    warned = [t for t in trust_report.get("tables", []) if t["warnings"]]
    if warned:
        # What the application will notice after the rollback (18-7): counted here, each one in
        # dfr tables and --json (27 lines of them buried the result).
        facts.append(Fact("table warnings", f"{count(sum(len(t['warnings']) for t in warned), 'warning')} on "
                          f"{count(len(warned), 'table')}" + (" (the warnings column above)" if table else "")))
    return facts


def _fact_lines(facts: Sequence[Fact], *, width: Optional[int] = None) -> list[str]:
    """The facts as ``render_text`` lays them out (label padded, the value wrapped under itself),
    for a section (F14). ``width``: the labels' column, when two sections align as one."""
    if not facts:
        return []
    width = max(len(fact.label) for fact in facts) if width is None else width
    return [line for fact in facts
            for line in prose_lines(fact.full_value, indent=0, hang=width + 4, width=WIDTH,
                                    lead=f"  {fact.label:<{width}}  ")]


def _when_verified(table: Mapping[str, Any], now: Optional[datetime], *, purged: bool = False) -> tuple[str, ...]:
    """A table's "last verified" cell, in the pieces a wrapped cell never cuts (S27): the time
    (``2026-12-06 21:15 UTC``), each note in brackets, ``before the last reset``, ``not verified
    since``. Joined by spaces, they read as the one line the cell was. ``purged``: the table is
    not verified since a dead-letter purge (``TableTrust.purged``), not since a reset."""
    state = table.get("trust")
    reloaded = table.get("reload_done_at")
    if state == "not_verified_since_reload" and reloaded:
        when = ["reloaded", f"{_moment(datetime.fromisoformat(reloaded), now)},", "not verified since"]
    elif state in ("reloading", "reload_unfinished"):
        when = [{"reloading": "reloading", "reload_unfinished": "reload not finished"}[state]]
    else:
        when = [_moment(datetime.fromisoformat(table["last_verified_at"]), now) if table["last_verified_at"]
                else "never"]
        if state == "not_verified_since_reset":
            when = [f"{when[0]},", "before the", "dead-letter purge"] if purged else [f"{when[0]},",
                                                                                   "before the last reset"]
        # A mismatch from before the last reload no longer speaks for the table (D44): the state says.
        if state == "differs" or (state is None and table["mismatching"]):
            when.append("(differs)")
    if table.get("extra_rows_not_checked"):
        when.append("(extra rows unchecked)")
    return tuple(when)


# A table name of at most this many characters shares its row of the trust table (ecommerce.order_items
# is 21): in 76 columns (S27), after the two counts, it leaves the last match 22, its widest piece
# ("(extra rows unchecked)").
_NAME_MAX = 25
# Holds a piece of a "last verified" cell together while it is wrapped; a space again when printed.
_GLUE = "\x00"


def _trust_rows(rows: Sequence[tuple[str, tuple[str, ...], str, str]]) -> list[str]:
    """The --verbose trust table (H29) within 76 columns (S27), its header and its columns as they
    were. The full test run of 2026-12-07 found it 85 columns wide: each column took its widest
    value, so a match of another UTC day (dated), a reload (80 columns at any hour) or a long name
    went past 76.

    Aligned, as dfr status --tables (status_cmd._columns), on the longest name of at most
    ``_NAME_MAX`` characters that leaves the last match room for its widest piece; a longer name
    stands alone on its line, its row below it. A last match wider than its column goes on below
    it, at its column, a piece never cut (``_when_verified``). A row that fits is one line, as it
    was; ``rows``: (table, the pieces of its last match, changed since, warnings)."""
    since_w = max(len("changed since"), *(len(r[2]) for r in rows))
    count_w = max(len("warnings"), *(len(r[3]) for r in rows)) + 2
    room = WIDTH - 2 - since_w - count_w        # the name and the last match, each with 2 spaces after it
    piece = max(len("last verified"), *(len(p) for r in rows for p in r[1]))
    fits = min(_NAME_MAX, room - 2 - piece - 2)
    name_w = max([len("table"), *(len(r[0]) for r in rows if len(r[0]) <= fits)]) + 2
    longest = max(len("last verified"), *(len(" ".join(r[1])) for r in rows))
    when_w = max(piece, min(longest, room - name_w - 2)) + 2
    lines = [f"  {'table':<{name_w}}{'last verified':<{when_w}}{'changed since':>{since_w}}{'warnings':>{count_w}}"]
    for name, pieces, since, warned in rows:
        glued = " ".join(p.replace(" ", _GLUE) for p in pieces)
        cell = [line.replace(_GLUE, " ") for line in prose_lines(glued, indent=0, hang=0, width=when_w - 2)]
        if len(name) > name_w - 2:
            lines.append(f"  {name}")
            name = ""
        lines.append(f"  {name:<{name_w}}{cell[0]:<{when_w}}{since:>{since_w}}{warned:>{count_w}}")
        lines += [f"  {'':<{name_w}}{more}" for more in cell[1:]]
    return lines


def _trust_section(trust_report: Mapping[str, Any], states: Mapping[str, TableTrust], *, verbose: bool,
                   now: Optional[datetime], facts: Sequence[Fact] = ()) -> Optional[tuple[str, list[str]]]:
    """By default, one line when every table is verified (the items name those that are not,
    D34); with --verbose, every table with its last match and the changes since (H29), in 76
    columns (``_trust_rows``), then the trust report's facts under it (finding F14)."""
    tables = list(trust_report.get("tables") or [])
    if verbose:
        lines: list[str] = []
        if tables:
            rows = []
            for t in tables[:MAX_TABLE_ROWS]:
                since = f"{t['changes_since_verified']:,}" if t["changes_since_verified"] is not None else "-"
                trusted = states.get(t["table"])
                rows.append((t["table"], _when_verified(t, now, purged=trusted is not None and trusted.purged is not None),
                             since, str(len(t["warnings"]) or "-")))
            lines = _trust_rows(rows)
            more = len(tables) - MAX_TABLE_ROWS
            if more > 0:
                lines.append(f"  … {more:,} more {'table' if more == 1 else 'tables'} in --json")
        lines += _fact_lines(facts)
        return ("trust report:", lines) if lines else None
    if tables and states and all(s.state == "verified" for s in states.values()):
        matches = [s.last_match_at for s in states.values() if s.last_match_at is not None]
        oldest = f", the oldest match {_moment(min(matches), now)}" if matches else ""
        return "", [f"trust report: {count(len(states), 'table')} verified{oldest}"]
    return None


def _sections(found: _Findings, *, frozen: bool, verbose: bool, now: Optional[datetime],
              plan: bool = True, facts: Sequence[Fact] = ()) -> list[tuple[str, list[str]]]:
    sections: list[tuple[str, list[str]]] = []
    section = _trust_section(found.trust, found.states, verbose=verbose, now=now, facts=facts)
    if section is not None:
        sections.append(section)
    if plan:
        sections.append(("plan:" if not frozen else "left to do:", _plan_lines(found, frozen)))
    return sections


def _facts(found: _Findings, now: datetime) -> list[Fact]:
    """The trust report's facts on a screen that shows its table with --verbose."""
    return _trust_facts(found.trust, now, table=bool(found.trust.get("tables")))


def _another(found: _Findings) -> str:
    """What the check --force does not accept found: ``not the cluster the first init recorded``."""
    return found.not_accepted[0].detail.split(":", 1)[0]


# --------------------------------------------------------------------------- the short screens (2026-12-18)


@dataclass(frozen=True)
class _Row:
    """One ``✗`` or ``!`` row of a short screen (conventions §2): the item's ``short``, and the step
    that clears it (``Check.step``), which next: gives for the first row."""

    mark: str
    text: str
    step: Optional[Step] = None
    label: str = ""


def _rank(row: _Row) -> int:
    """The screen's order of the rows (G10's code changes): a step that waits first, a one-command
    fix next, a ``dfr help`` step last. The JSON keeps the items' order."""
    commands = row.step[1] if row.step else ()
    text = commands[0].text if commands else ""
    if "--wait" in text.split():
        return 0
    return 2 if text.startswith("dfr help ") else 1


def _screen_rows(items: Sequence[Check]) -> tuple[list[_Row], list[_Row]]:
    """The ``✗`` rows (failed items) and the ``!`` rows (looks, and notes with a row: a command in
    progress) of the items with a ``short``; one line of it per row (the tables that differ can be
    two). An item with no ``short`` stays in the log; ``""``: an earlier row speaks for it."""
    fails: list[_Row] = []
    looks: list[_Row] = []
    for item in items:
        if not item.short:
            continue
        rows = fails if item.state == "fail" else looks if item.state in ("warn", "info") else None
        if rows is None:
            continue
        for text in item.short.split("\n"):
            row = _Row("✗" if rows is fails else "!", text, item.step, item.label)
            if all(other.text != row.text for other in rows):
                rows.append(row)
    return sorted(fails, key=_rank), sorted(looks, key=_rank)


def _row_lines(fails: Sequence[_Row], looks: Sequence[_Row] = (), *, color: bool) -> list[str]:
    lines: list[str] = []
    for row in fails:
        lines += blocker_row(row.text, color=color).split("\n")
    for row in looks:
        lines += look_row(row.text, color=color).split("\n")
    return lines


def _first_step(fails: Sequence[_Row], looks: Sequence[_Row], default: Optional[Step] = None) -> Optional[Step]:
    """next:'s step: the first ``✗`` row's, else the first ``!`` row's, else ``default``."""
    for row in (*fails, *looks):
        if row.step is not None:
            return row.step
    return default


def _next(step: Optional[Step], *, color: bool) -> list[str]:
    if step is None:
        return []
    label, commands = step
    return next_block(label, commands[:1], color=color)


def _stale_rows(found: _Findings) -> list[_Row]:
    """A match older than ``VERIFY_STALE_HOURS`` (G10-02, G10-05): one ``!`` row, with the compare
    as its step (``rollback --verify`` compares every table)."""
    stale_at = _now() - timedelta(hours=VERIFY_STALE_HOURS)
    stale = sorted(key for key, table in found.states.items()
                   if table.state == "verified" and table.last_match_at is not None and table.last_match_at < stale_at)
    if not stale:
        return []
    return [_Row("!", f"{count(len(stale), 'table')} last matched DSQL over {VERIFY_STALE_HOURS}h ago",
                 _one_line_verify(stale, f"compare {_them(len(stale))} with DSQL again",
                                  "compare every table with DSQL again"), "verified")]


def _one_line_verify(tables: Sequence[str], label: str, every: str) -> Step:
    """A next: that compares ``tables`` when ``dfr verify --tables …`` fits on its line; else every
    table (``every``): the --tables lists leave the screen (G10-01), and the item's commands keep
    them for the JSON and the log."""
    command = _verify_tables(tables)
    if cells("    " + shown(command.text)) <= WIDTH:
        return (label, (command,))
    return (every, (dfr("verify"),))


def _set_rows(document: Mapping[str, Any]) -> list[_Row]:
    """A dry run judged with ``--set`` (W13): a ``!`` row, so that a ``| tee`` copy keeps it too."""
    values = list(document.get("overrides") or ())
    if not values:
        return []
    sets = " ".join(f"--set {value}" for value in values)
    return [_Row("!", f"judged with {sets}, this run only",
                 ("check it without --set", (dfr("rollback", "--dry-run"),)), "overrides")]


def _unsearched(found: _Findings) -> set[str]:
    return {t["table"] for t in found.trust.get("tables", []) if t.get("extra_rows_not_checked")}


def _differing(found: _Findings) -> list[str]:
    """The tables that differ, as ``_check_verified`` lists them (not those no pass can clear)."""
    unsearched = _unsearched(found)
    return sorted(key for key, table in found.states.items() if table.state == "differs" and key not in unsearched)


def _with_names(found: _Findings, fails: list[_Row]) -> list[_Row]:
    """The walkthrough's form (G10-01b): when the tables that differ, only in rows replication
    never wrote, are the screen's only ``✗`` row, the row names them, up to three on one line,
    then how many more."""
    if len(fails) != 1 or fails[0].label != "verified" or not fails[0].text.endswith(NEVER_WROTE):
        return fails
    tables = _differing(found)
    if len(tables) < 2 or not fails[0].text.startswith(f"{len(tables)} tables "):
        return fails
    # As many names as keep them on one line under the row (k=1 even when it is still too long:
    # a one-word line), then how many more.
    for k in (3, 2, 1):
        names = ", ".join(tables[:k]) + (f" and {len(tables) - k} more" if len(tables) > k else "")
        if cells("    " + names) <= WIDTH:
            break
    return [dataclasses.replace(fails[0], text=f"{fails[0].text}: {names}")]


_TRAILING = re.compile(r" \([^()]*\)$")


def _proof_failures(found: _Findings) -> bool:
    """Every failed check is about the proof that the tables equal DSQL (``verified``, ``verify``)."""
    failures = found.checks.failures
    return bool(failures) and all(check.label in ("verified", "verify") for check in failures)


def _dry_run_reason(found: _Findings, fails: Sequence[_Row]) -> list[str]:
    """Line 1's forms after ``dry run: `` (G10-01, G10-02): a refusal counts the tables not proven
    equal when every failure is about that proof; one row of another kind says that row; several,
    how many fail. Over 76 cells: without ``now``, then without ``of <m>``; never a cut text."""
    failures = found.checks.failures
    if not failures:
        tables = found.states
        why = "every table matches DSQL" if tables and all(t.state == "verified" for t in tables.values()) \
            else "every check passes"
        return [f"a rollback would go ahead ({why})"]
    not_equal = len(found.unproven) or sum(1 for table in found.states.values() if table.state != "verified")
    if _proof_failures(found) and not_equal:
        of_whole = f"{not_equal} of {count(max(len(found.states), not_equal), 'table')}"
        return [f"a rollback now would be refused ({of_whole} not proven equal)",
                f"a rollback would be refused ({of_whole} not proven equal)",
                f"a rollback would be refused ({count(not_equal, 'table')} not proven equal)"]
    k = len(fails) or len(failures)
    counted = _count(k, "check fails", "checks fail")
    forms = []
    if len(fails) == 1:
        said = _TRAILING.sub("", fails[0].text)
        forms = [f"a rollback now would be refused ({said})", f"a rollback would be refused ({said})"]
    return [*forms, f"a rollback now would be refused ({counted})", f"a rollback would be refused ({counted})"]


def _logged_item(check: Check) -> Check:
    """An item as the full rendering shows it (G10-09): no remedy and no copy block (next: is the one
    step), its hint kept; the target's match with the endpoint, which stands alone on its line."""
    item = dataclasses.replace(check, action=None, commands=(), alternatives=())
    if check.label == "target" and check.state == "ok" and check.detail.endswith(", as the first init recorded"):
        item = dataclasses.replace(item, detail="as the first init recorded: "
                                   + check.detail[:-len(", as the first init recorded")])
    return item


def _full_lines(found: _Findings, head: Sequence[str], heading: str, *, items: Optional[Sequence[Check]] = None,
                sections: Sequence[tuple[str, list[str]]] = (), config_label: str, color: bool,
                next_lines_: Sequence[str] = (), extra: Sequence[str] = ()) -> list[str]:
    """The full rendering (G10-09; what --verbose prints and the log keeps): the short screen's line
    1 and rows, ``<heading>:`` over every item (``_logged_item``), the sections (the trust report
    with its facts, the plan), ``extra``, the configuration with dfr's version, then next:."""
    shown = [_logged_item(check) for check in (found.checks.items if items is None else items)]
    listed = Report(command="rollback", config="", checks=shown, verdict="-", state="-", sections=list(sections))
    body = render_text(listed, verbose=True, title=False, facts=False, show_next=False, color=color).split("\n")[1:]
    lines = [*head]
    if shown:
        lines += ["", f"{heading.rstrip(':')}:"]
    elif body and body[0].strip():
        lines.append("")
    lines += body
    lines += [*extra]
    lines += ["", f"config: {config_label} (dfr {__version__})"]
    if next_lines_:
        lines += ["", *next_lines_]
    return lines


@dataclass(frozen=True)
class _Text:
    """A screen and its full rendering (decision 1: the log keeps the full one); ``details``: a dim
    ``details:`` line follows on the terminal (after a failure only)."""

    screen: str
    full: str
    details: bool = False


def _emit(out: TextIO, build: Callable[[bool], _Text], *, verbose: bool, color: bool, end: str = "\n") -> None:
    """Print ``build``'s screen (its full rendering with --verbose) and keep the plain full
    rendering in the activity record (``activity.show``); the ``details:`` line on the terminal
    only, after a failure (conventions §7)."""
    text = build(color)
    plain_text = build(False) if color else text
    activity.show(out, (text.full if verbose else text.screen) + end, full=plain_text.full + end)
    if text.details and not verbose:
        lines = details_lines(color=color)
        if lines:
            activity.show(out, "\n".join(lines) + "\n", full="")


def _took(document: Mapping[str, Any]) -> str:
    return format_duration(document.get("duration_seconds") or 0.0)


def _dry_run_text(found: _Findings, document: Mapping[str, Any], config_label: str, *, piped: bool,
                  color: bool) -> _Text:
    """The dry run (G10-01, 01b, 02, 03, 09): ``dry run: a rollback now would be refused (…)`` or
    ``… would go ahead (…)``, the ✗ rows, the ! rows with a remedy (a stale match, --set), one
    next:: the first row's step, else the real rollback, only on its day."""
    fails, looks = _screen_rows(found.checks.items)
    looks = [*looks, *_stale_rows(found), *_set_rows(document)]
    fails = _with_names(found, fails)
    first = state_line("dry run", _dry_run_reason(found, fails), took=document.get("duration_seconds"), color=color)
    rows = _row_lines(fails, looks, color=color)
    step = _first_step(fails, looks, ROLLBACK_DAY_PIPED if piped else ROLLBACK_DAY)
    following = _next(step, color=color)
    now = _now()
    facts = _facts(found, now)
    full = _full_lines(found, [first, *rows], f"checks ({_took(document)}; this dry run is recorded on the target)",
                       sections=_sections(found, frozen=False, verbose=True, now=now, facts=facts),
                       config_label=config_label, color=color, next_lines_=following)
    return _Text(skeleton(first, rows, following), "\n".join(full))


def _change_rows(found: _Findings) -> list[tuple[str, str]]:
    """The preview's rows (G10-05): the database by its id, replication frozen and what stays in
    DSQL, each counter advanced, each trigger as it comes back."""
    rows = [("database", f"{found.host_label} becomes the application's"),
            ("replication", "frozen; what DSQL commits after that stays in DSQL")]
    rows += _left_rows(found)
    return rows


def _left_rows(found: _Findings) -> list[tuple[str, str]]:
    """The counters and the triggers a rollback changes (the preview's rows, and what a frozen
    target has left)."""
    rows = [("counter", f"{g.label}: next {g.next_value:,} → {g.new_next:,}") for g in found.generators if g.needed]
    owner = f"{found.existing}'s owner" if found.existing else "a DBA"
    for t in found.trigger_checks:
        if not found.restore_triggers:
            rows.append(("trigger", f"{t.trigger} left for {owner}"))
        elif found.existing and t.definer:
            rows.append(("trigger", f"{t.trigger} created again as its definer {t.definer}"))
        else:
            rows.append(("trigger", f"{t.trigger} created again"))
    return rows


def _change_header(found: _Findings, *, color: bool, action: str = "change", note: Optional[str] = "cannot be undone") -> str:
    """``would change in <Region>, account <id> (cannot be undone):``; without an RDS name, the
    database by its address: ``would change the database at <host> (cannot be undone):``, or
    ``would change the target (…):`` when the address is too long for the line (the database row
    names it)."""
    if found.region and found.aws_account:
        return preview_header(action, region=found.region, account=found.aws_account, note=note, color=color)
    joined = " " if action == "change" else " of "
    named = f"{action}{joined}the database at {found.host_label}"
    if cells(preview_header(named, note=note)) > WIDTH:
        named = f"{action}{joined}the target"
    return preview_header(named, note=note, color=color)


def _preview_text(found: _Findings, document: Mapping[str, Any], config_label: str, *, color: bool) -> _Text:
    """The real rollback's screen before its questions (G10-05, G10-06): what changes and where,
    then after one blank line the ``!`` rows to see before the word and the ``✗`` rows ``force``
    would accept. The full rendering: every check, the trust report, the plan (G10-09's form)."""
    fails, looks = _screen_rows(found.checks.items)
    looks = [*looks, *_stale_rows(found)]
    lines = [_change_header(found, color=color), *preview_rows(_change_rows(found))]
    marks = [*(look_row(row.text, color=color) for row in looks), *(blocker_row(row.text, color=color) for row in fails)]
    marks = [line for mark in marks for line in mark.split("\n")]
    if marks:
        lines += ["", *marks]
    now = _now()
    facts = _facts(found, now)
    full = _full_lines(found, lines, f"checks ({_took(document)})",
                       sections=_sections(found, frozen=False, verbose=True, now=now, facts=facts),
                       config_label=config_label, color=color)
    return _Text("\n".join(lines), "\n".join(full))


_PHRASES = (
    (re.compile(r"^(\d[\d,]*) tables? (?:is|are) not verified yet\b|^(\d[\d,]*) tables? (?:was|were) never verified\b"),
     lambda n: f"{count(n, 'table')} not verified"),
    (re.compile(r"^(\d[\d,]*) tables? differs? from DSQL\b"), lambda n: f"{n:,} that {'differs' if n == 1 else 'differ'} "
                                                                      "from DSQL"),
    (re.compile(r"^(\d[\d,]*) tables? cannot be verified\b"), lambda n: f"{n:,} that cannot be verified"),
)


def _accepted_phrase(text: str) -> str:
    """A ✗ row as the done screen's ``accepted with force:`` names it (G10-08), in tables:
    ``3 tables not verified``, ``3 that differ from DSQL``, ``the application's last writes to DSQL``."""
    if text.startswith("the application still writes to DSQL") or text.startswith("the application's writes"):
        return "the application's last writes to DSQL"
    if text.startswith("cannot tell whether target.host"):
        return "an unconfirmed target.host"
    if " differs from DSQL" in text and not text[:1].isdigit():
        return "1 that differs from DSQL"
    for pattern, said in _PHRASES:
        match = pattern.match(text)
        if match:
            number = next(group for group in match.groups() if group)
            return said(int(number.replace(",", "")))
    return _TRAILING.sub("", text)


def _accepted_row(found: _Findings) -> Optional[str]:
    """``accepted with force: 3 tables not verified, 3 that differ from DSQL``; over 76 cells,
    ``accepted with force: 2 failing checks``."""
    fails, _ = _screen_rows(found.checks.failures)
    if not found.checks.failures:
        return None
    phrases = list(dict.fromkeys(_accepted_phrase(row.text) for row in fails))
    text = f"accepted with force: {', '.join(phrases)}"
    if not phrases or cells(text) > WIDTH - 4:
        text = f"accepted with force: {count(len(fails) or len(found.checks.failures), 'failing check')}"
    return text


_NOUNS = {"holds": "held records", "dead letters": "dead letters", "transactions": "incomplete transactions"}


def _need_text(check: Check) -> str:
    """What the application's database needs before it writes, in words (G10-06): the commands go
    to the log record."""
    if check.label in _NOUNS:
        return f"before the application writes, review the {_NOUNS[check.label]}"
    if check.code == "target_unsure":
        return "before the application writes, check where target.host points"
    if check.label == "settings":
        return "before the application writes, fix the server settings"
    if check.label == "triggers" and " left for " in check.detail:
        # Left by configuration (rollback.restore_triggers: false), not a failure: the block of
        # statements under the rows says what to create (F4).
        return "before the application writes, create the " + (
            "trigger below" if check.detail.startswith("1 saved trigger ") else "triggers below")
    if check.label == "triggers" and " as their definer" not in check.detail and " as its definer" not in check.detail:
        return "before the application writes, fix the triggers not created again"
    if check.label == "triggers":
        return "before the application writes, check the triggers' privileges"
    return f"before the application writes, see the {check.label} check"


def _endpoint_alone(check: Check, host: str) -> Check:
    """The target item as the done screen's full rendering lists it (F2): ``writer endpoint:``
    first, so that the endpoint stands alone on its line (a one-word line, nothing glued to it, as
    a value to copy) instead of running past 76 cells with its colon; the rest under it. Any other
    item as it is. --json keeps the item's own words."""
    if check.label != "target" or not check.detail.startswith(f"{host}: "):
        return check
    return dataclasses.replace(check, detail=f"writer endpoint: {host}\n{check.detail[len(host) + 2:]}")


def _target_short(cfg: ReplicatorConfig, existing: Optional[str]) -> str:
    """The done screen's ``!`` row (G10-06): what the application's database needs before it takes
    the load, from ``_target_item``."""
    from ..startup import _made_by_clone

    if existing or cfg.target.existing:
        return "dfr changed none of its settings: check them with its owner"
    if _made_by_clone(cfg):
        return "before it takes the load, set backup retention, readers, monitoring"
    return "before the load, set deletion protection, backups, readers, monitoring"


def _failed_at(failed: Sequence[Mapping[str, Any]]) -> str:
    kind = str(failed[0].get("action") or "")
    if kind == "restore trigger":
        return "the triggers"
    if kind.startswith("advance "):
        return "the counters"
    return "a step"


def _applied_text(cfg: ReplicatorConfig, options: CutbackOptions, found: _Findings, document: Mapping[str, Any],
                  state: lease.LeaseState, config_label: str, *, color: bool) -> _Text:
    """After the freeze (G10-06, G10-08): ``done: <db> is the application's database now``, the
    ✗ row of what force accepted, the ! rows of what it needs before the load, a DBA's statements,
    and next: the writer endpoint; or ``stopped at <step>`` when a step failed, with what failed and
    to finish it. The steps, the record and the trust facts go to the full rendering."""
    failed = [a for a in found.actions if not a.get("ok")]
    groups = _after_freeze_groups(found, failed)
    took = document.get("duration_seconds")
    rows: list[str] = []
    if failed:
        first = state_line(f"stopped at {_failed_at(failed)}", "replication stays frozen", took=took, color=color)
        for action in failed:
            rows += blocker_row(_action_text(action, _now()), color=color).split("\n")
    else:
        # An id too long for the line (63 characters at most): the endpoint under next: names it.
        first = state_line("done", [f"{found.host_label} is the application's database now",
                                    "the target is the application's database now"], took=took, color=color)
        accepted = _accepted_row(found) if document.get("forced") else None
        if accepted:
            rows += blocker_row(accepted, color=color).split("\n")
        rows += look_row(_target_short(cfg, found.existing), color=color).split("\n")
    needs = list(dict.fromkeys(_need_text(check) for check in groups.needs))
    for text in needs:
        rows += look_row(text, color=color).split("\n")
    dba = [a for a in found.actions if a["action"] == "trigger for a DBA"]
    statements: list[str] = []
    if dba:
        who = f"{found.existing}'s owner" if found.existing else "a DBA"
        statements = [f"for {who}, before the application writes:",
                      *(line for a in dba for line in _statement_lines(a["note"]))]
    if failed:
        following = next_block("fix the cause, then finish it", dfr("rollback"), color=color)
    else:
        following = next_block(ENDPOINT_NOTE, value=cfg.target.host, color=color)
    head = [first, *rows]
    screen_lines = [*head, *(["", *statements] if statements else [])]
    report = _applied_screen(cfg, options, found, document, state, config_label, verbose=True)
    listed = dataclasses.replace(report, state="-", next=(), next_note=None, data={},
                                 checks=[_endpoint_alone(check, cfg.target.host) for check in report.checks])
    body = render_text(listed, verbose=True, title=False, facts=False, show_next=False, color=color).split("\n")[1:]
    full = [*head, *([""] if body and body[0].strip() else []), *body, "",
            f"config: {config_label} (dfr {__version__})", "", *following]
    return _Text(skeleton("\n".join(screen_lines), (), following), "\n".join(full), details=bool(failed))


def _refused_text(options: CutbackOptions, found: _Findings, document: Mapping[str, Any], config_label: str, *,
                  script: bool, waited: bool = False, color: bool) -> _Text:
    """A refusal (``--apply`` with a check failing and no --force, a check --force does not accept,
    a check that got worse right before the freeze): ``refused: …``, the ✗ rows, one next:. The
    forced rollback a script may type (the old ``Or,`` line) goes to the full rendering."""
    screen = _refused_screen(options, found, document, config_label, verbose=True, script=script, waited=waited)
    if found.not_accepted:
        first = state_line("refused", [f"target.host is {_another(found)}", "target.host is another cluster"],
                           color=color)
        rows: list[str] = []
        following = next_block(_point_step(found.existing, "roll back again"), dfr("rollback"), color=color)
    elif found.changed:
        during = "the wait" if waited else "the checks"
        first = state_line("refused", f"{count(len(found.changed), 'check')} got worse during {during}", color=color)
        changed, _ = _screen_rows([dataclasses.replace(c, short=c.short or _gist(c)) for c in found.changed])
        rows = _row_lines(changed, color=color)
        following = next_block("check again, and decide on what it finds now", dfr("rollback"), color=color)
    else:
        fails, looks = _screen_rows(found.checks.items)
        n = len(fails) or len(found.checks.failures)
        first = state_line("refused", [f"{_count(n, 'check fails', 'checks fail')}, and --force was not given",
                                       _count(n, "check fails", "checks fail")], color=color)
        rows = _row_lines(fails, color=color)
        following = _next(_first_step(fails, looks, CHECK_AGAIN_NEXT), color=color)
    alternative = screen.data.get("or_next")
    extra: list[str] = []
    if alternative and not found.not_accepted and not found.changed:
        note, commands = alternative
        extra = ["", *command_lines(note, commands, here="host", label="Or,", label_indent=0, color=color)]
    now = _now()
    facts = _facts(found, now)
    full = _full_lines(found, [first, *rows], f"checks ({_took(document)})", items=screen.checks,
                       sections=_sections(found, frozen=False, verbose=True, now=now, plan=False, facts=facts),
                       config_label=config_label, color=color, next_lines_=following, extra=extra)
    return _Text(skeleton(first, rows, following), "\n".join(full))


def _frozen_text(found: _Findings, document: Mapping[str, Any], config_label: str, *, dry_run: bool,
                 piped: bool = False, color: bool) -> _Text:
    """A frozen target (§7.4): the rollback that froze it finished (``nothing to do``), or what is
    left of it: as a dry run (``dry run: the rollback is not finished …`` and next: to finish it in
    a terminal), or the terminal's preview before ``Type rollback to finish the rollback``."""
    now = _now()
    applied = found.applied
    fails, looks = _screen_rows(found.checks.items)
    rows = _row_lines(fails, looks, color=color)
    screen = _frozen_screen(found, document, config_label, verbose=True, dry_run=dry_run, piped=piped)
    if applied is not None and applied.finished_at is not None:
        recorded = applied.report if isinstance(applied.report, dict) else {}
        by = recorded.get("by") or _frozen_by(recorded)
        finished = f"the rollback finished at {_moment(applied.finished_at, now)}"
        first = state_line("nothing to do", [*([f"{finished} by {by}; replication is frozen", f"{finished} by {by}"]
                                               if by else [f"{finished}; replication is frozen"]), finished],
                           color=color)
        label, commands = _done_step()
        following = next_block(label, commands, color=color)
        facts = _trust_facts(recorded.get("trust") or found.trust, now)
        reason = recorded.get("reason") or _frozen_reason(recorded)
        sections = [("recorded with the rollback:", _fact_lines(
            [*([Fact("by", str(by))] if by else []), *([Fact("reason", str(reason))] if reason else [])])),
            ("trust report:", _fact_lines(facts))]
        full = _full_lines(found, [first, *rows], f"checks ({_took(document)})",
                           sections=[s for s in sections if s[1]], config_label=config_label, color=color,
                           next_lines_=following)
        return _Text(skeleton(first, rows, following), "\n".join(full))
    left = _left(found)
    sections = _sections(found, frozen=True, verbose=True, now=now, facts=_facts(found, now))
    if dry_run:
        first = state_line("dry run", [f"the rollback is not finished: replication is frozen, {count(left, 'step')} "
                                       f"{_be(left)} left", f"the rollback is not finished ({count(left, 'step')} "
                                                            "left)"], color=color)
        label = "finish it without the pipe" if piped else "finish it in a terminal"
        following = next_block(label, dfr("rollback"), color=color)
        full = _full_lines(found, [first, *rows], f"checks ({_took(document)})", sections=sections,
                           config_label=config_label, color=color, next_lines_=following)
        return _Text(skeleton(first, rows, following), "\n".join(full))
    del screen
    lines = [_change_header(found, color=color, action="finish the rollback", note=None),
             *preview_rows([("database", f"{found.host_label} becomes the application's"), *_left_rows(found),
                            ("record", "the rollback as finished")])]
    if rows:
        lines += ["", *rows]
    full = _full_lines(found, lines, f"checks ({_took(document)})", sections=sections, config_label=config_label,
                       color=color)
    return _Text("\n".join(lines), "\n".join(full))


def _done_step() -> Step:
    """After a finished rollback: keep replication off at boot while its unit still starts it (bare
    dfr says the same), else the teardown once the fallback is no longer needed (it asks)."""
    if _unit_enabled():
        return "keep replication off at boot", (stop_command(disable=True),)
    return "once the fallback is no longer needed, take it down", (dfr("teardown"),)


def _check_screen(found: _Findings, document: Mapping[str, Any], config_label: str, *, verbose: bool) -> Report:
    """What the checks found on a target that is not frozen: the verdict (``rollback would
    proceed`` or ``would refuse``, and how long the checks took), the items, the trust report and
    the plan. The terminal's flow shows it before its questions (D36); the dry run is it."""
    now = _now()
    failures = found.checks.failures
    took = f" (checks took {format_duration(document['duration_seconds'])})"
    would = (f"rollback would refuse: {_count(len(failures), 'check fails', 'checks fail')}{took}" if failures
             else f"rollback would proceed{took}")
    if found.not_accepted:
        would = f"rollback would refuse: target.host is {_another(found)}{took}"
    code = (ExitCode.CONFIG_ERROR if found.not_accepted else ExitCode.RUNTIME_ERROR if failures else ExitCode.OK)
    facts = _facts(found, now)
    return Report(command="rollback", config=config_label, checks=_one_remedy(found.checks.items),
                  facts=facts, verdict=would, exit_code=code,
                  sections=_sections(found, frozen=False, verbose=verbose, now=now, facts=facts))


# A rehearsal that would proceed: what the real rollback needs, with no command (a rehearsal is
# usually run on a normal day; finding F10).
REHEARSED = ("nothing to do now; on the day of a real rollback, stop the application's writes to DSQL first, then "
             "roll back in a terminal, which asks before each step (getting started, The real rollback)")
# The same, for dfr rollback typed in a terminal whose output is a pipe (dfr rollback | tee): why it
# was the dry run instead of "nothing to do now", and the command, without the pipe.
REHEARSED_PIPED = (f"{prompt.PIPED}; on the day of a real rollback, stop the application's writes to DSQL first, "
                   "then run it without the pipe, which asks before each step (getting started, The real rollback)")
# Why, after the way, in the "Or," line of a dry run that would refuse under a pipe.
PIPED_HERE = "stdout is not a terminal here"


def _dry_run_screen(found: _Findings, document: Mapping[str, Any], config_label: str, *, verbose: bool,
                    piped: bool = False) -> Report:
    """The rehearsal, recorded (S44): ``dry run recorded: rollback would …; nothing changed on the
    target``. It asks nothing, so it names no command to confirm; the items carry theirs. Its
    ``next:`` is the text's alone (the JSON's ``next`` stays empty): rehearse again once the
    items are fixed, or what the real rollback needs (the 2026-12-07 output review, F10). Failed
    checks --force accepts have the other way on after it, in words: on the day, the terminal's
    rollback asks before it accepts them (the review of the K6 patch). ``piped``: ``dfr rollback``
    typed in a terminal whose output is a pipe; a rehearsal that would proceed says so in
    ``nothing to do now``'s place, with ``dfr rollback`` to run without the pipe
    (``REHEARSED_PIPED``), and the other way on says "without the pipe (stdout is not a terminal
    here)" for "in a terminal" (the benchmark review of 2026-12-09, rank 10). A target that is
    not accepted names no pipe: target.host comes first."""
    screen = _check_screen(found, document, config_label, verbose=verbose)
    if found.not_accepted:
        tail = command_lines(f"point target.host at {_pointed(found)}, then rehearse again",
                             (dfr("rollback", "--dry-run"),), here="host", label="next:", label_indent=0)
    elif found.checks.failures:
        # Every one --force accepts: the other way on, said without a command to confirm (a
        # rehearsal names none, S44), as the refusal of --apply names it (the review of the K6 patch).
        them = _them(len(found.checks.failures))
        tail = command_lines("fix the items above, then rehearse again", (dfr("rollback", "--dry-run"),),
                             here="host", label="next:", label_indent=0)
        # Under a pipe the way is the same, said as a way: without the pipe, with why after it (it
        # read as if the pipe accepted them: the review of the safety batch, W4).
        where = f"without the pipe ({PIPED_HERE})" if piped else "in a terminal"
        tail += prose_lines(f"Or, on the day of a real rollback, accept {them} on purpose: {where}, the "
                            f"rollback asks before it accepts {them}", indent=0, hang=0, width=WIDTH)
    elif piped:
        tail = command_lines(REHEARSED_PIPED, (dfr("rollback"),), here="host", label="next:", label_indent=0)
    else:
        tail = prose_lines(f"next: {REHEARSED}", indent=0, hang=0, width=WIDTH)
    # Judged with a --set value: said in the verdict, which a | tee copy and --json keep (the note
    # on stderr is the run's alone; the review of the safety batch, W13).
    sets = " ".join(f"--set {value}" for value in document.get("overrides") or ())
    rehearsed = f"; rehearsed with {sets} (this command only; a rollback runs without it)" if sets else ""
    return dataclasses.replace(screen, verdict=f"{DRY_RUN_RECORDED}: {screen.verdict_line}; nothing changed on the "
                                               f"target{rehearsed}",
                               more_command=dfr("rollback", "--dry-run", "--verbose"),
                               data={**screen.data, "text_tail": tail})


def _unit_enabled() -> bool:
    """Whether the replicator's unit still starts at boot (``dfr`` alone asks the same,
    next_cmd)."""
    unit = systemd.read_unit(systemd.UNIT)
    return unit is not None and unit.load != "not-found" and unit.enabled in ("enabled", "enabled-runtime")


def _done_next() -> tuple[str, tuple[Command, ...]]:
    """After a finished rollback: nothing to do for it now; how to replicate into the target
    again, then the likely next step, the teardown once the fallback is no longer needed, with
    ``dfr stop --disable`` first while the replicator's unit still starts at boot, as ``dfr`` alone
    says. It was "next: nothing to do; to replicate into it again: (runbook, …)", a colon that led
    to a citation (the 2026-12-07 output review, findings F16 and NS16)."""
    enabled = _unit_enabled()
    take = "keep replication off at boot and take it down" if enabled else "take it down"
    note = (f"nothing to do now; to replicate into it again, see {RETURN_SECTION}; once the fallback is no longer "
            f"needed, {take} (it shows what it removes, then asks)")
    return note, ((stop_command(disable=True),) if enabled else ()) + (dfr("teardown"),)


def _frozen_screen(found: _Findings, document: Mapping[str, Any], config_label: str, *, verbose: bool,
                   dry_run: bool, piped: bool = False) -> Report:
    """A frozen target: the rollback that froze it, from its apply row, or what is left to do when
    it did not finish: its steps, counted, the record of the finish last (finding F17). ``dry_run``:
    without a terminal (nothing recorded, nothing asked), its next is ``dfr rollback``, which in a
    terminal shows what is left and asks to finish it (S4); otherwise the terminal's screen before
    that question. ``piped``: a terminal whose output is a pipe, said in the note, which names the
    same command without the pipe (the benchmark review of 2026-12-09, rank 10)."""
    now = _now()
    applied = found.applied
    items = _one_remedy(found.checks.items)
    code = ExitCode.RUNTIME_ERROR if found.checks.failures else ExitCode.OK
    if applied is not None and applied.finished_at is not None:
        recorded = applied.report if isinstance(applied.report, dict) else {}
        by = recorded.get("by") or _frozen_by(recorded)
        reason = recorded.get("reason") or _frozen_reason(recorded)
        verdict = (f"rollback completed at {_moment(applied.finished_at, now)}" + (f" by {by}" if by else "")
                   + (f" (reason: {reason})" if reason else "") + "; replication is frozen")
        facts = _trust_facts(recorded.get("trust") or found.trust, now)
        note, commands = _done_next()
        return Report(command="rollback", config=config_label, checks=items, facts=facts, verdict=verdict,
                      sections=[("trust report:", _fact_lines(facts))] if verbose and facts else [],
                      next_note=note, next=commands, exit_code=code)
    left = _left(found)
    unfinished = f"rollback not finished: replication is frozen; {count(left, 'step')} {_be(left)} left"
    facts = _facts(found, now)
    screen = Report(command="rollback", config=config_label, checks=items, facts=facts, verdict=unfinished,
                    sections=_sections(found, frozen=True, verbose=verbose, now=now, facts=facts), exit_code=code)
    if not dry_run:
        return screen
    # Its More is the dry run again: in a terminal, dfr rollback --verbose would ask to finish it.
    note = f"{prompt.PIPED}; {FINISH_PIPED}" if piped else FINISH_NOTE
    return dataclasses.replace(screen, next_note=note, next=(dfr("rollback"),),
                               more_command=dfr("rollback", "--dry-run", "--verbose"))


def _frozen_by(recorded: Mapping[str, Any]) -> Optional[str]:
    """Who froze it, from an apply row an earlier version wrote: its freeze action."""
    for action in recorded.get("actions") or ():
        if isinstance(action, dict) and action.get("action") == "freeze replication" and action.get("by"):
            return freeze_owner(action["by"])
    return None


def _frozen_reason(recorded: Mapping[str, Any]) -> Optional[str]:
    for action in recorded.get("actions") or ():
        if isinstance(action, dict) and action.get("action") == "freeze replication" and action.get("reason"):
            return str(action["reason"])
    return None


def _already(cfg: ReplicatorConfig, options: CutbackOptions, state: lease.LeaseState, applied: cutback_log.Entry,
             config_label: str, out: TextIO, as_json: bool, color: bool) -> int:
    """``--apply`` on a target whose rollback finished: nothing to do, and no new row."""
    finished = applied.finished_at
    assert finished is not None
    note, commands = _done_next()
    screen = Report(command="rollback", config=config_label, checks=[],
                    verdict=f"rollback already complete at {_moment(finished)}: nothing changed",
                    next_note=note, next=commands, exit_code=ExitCode.OK)
    # The keys of every rollback document (--json is additive), with what the finished rollback
    # recorded (its trust report and lag at the freeze, who and why); this run did nothing.
    recorded = applied.report if isinstance(applied.report, dict) else {}
    kept = ("verdict", "lag", "writes", "orphans", "sequences", "triggers", "trust", "verify", "target_identity",
            "resync", "reason", "by")         # not what an earlier version's row held besides
    document = {**{k: recorded.get(k) for k in kept},
                "schema_version": SCHEMA_VERSION, "replicator_version": __version__, "config": config_label,
                "mode": options.mode, "engine": cfg.target.engine, "forced": False, "refused": False,
                "would_apply": False, "already_complete": True,
                "frozen_at": state.frozen_at.isoformat() if state.frozen_at else None,
                "completed_at": finished.isoformat(), "checks": [], "blockers": [], "actions": [],
                "duration_seconds": 0.0}
    return _show(out, screen, document, options=options, as_json=as_json, color=color, verbose=False,
                 text=lambda paint: _already_text(finished, paint))


def _already_text(finished: datetime, color: bool) -> _Text:
    """``--apply`` on a target whose rollback finished: nothing to do, and no new row."""
    first = state_line("nothing to do", f"the rollback already finished at {_moment(finished)}", color=color)
    label, commands = _done_step()
    text = skeleton(first, (), next_block(label, commands, color=color))
    return _Text(text, text)


def _refused_screen(options: CutbackOptions, found: _Findings, document: Mapping[str, Any], config_label: str, *,
                    verbose: bool, script: bool = True, waited: bool = False) -> Report:
    """``--apply`` refused: a check fails (without --force), one --force does not accept, or a
    check got worse right before the freeze (with --force or without). The terminal's flow ends on
    it for a check --force does not accept (finding F19), and ``--apply`` in a terminal for a
    check that fails without --force.

    Without --force its next is to fix the items and check again, with the command; the forced
    rollback is on an "Or," line of its own after it: "next: fix the items above and check again,
    or accept them on purpose,\nconfirmed:" left the one line to copy the one that cannot be
    undone (finding F3). ``script``: the refusal of an ``--apply`` that asked nothing (no
    terminal, ``--json``, ``--yes``), whose forced line is a script's, ``--apply --yes --force``,
    confirmed, as the --json document's ``confirmed: true`` has always said; in a terminal's flow
    it is a person's, without ``--yes``: pasted there it shows the checks and asks the word
    rollback (rank 9 of the 2026-12-09 CLI benchmark; A-S1 of batch A's review). The --json
    document's next names both, the forced one last (``data["or_next"]``, ``_show``): it had lost
    the second.
    A check that got worse during the checks refuses even with --force (D95): what the first look
    found, --force accepted it, so it says so, without the remedy that ended "or accept it with
    --force" (finding F4). ``waited``: it got worse during ``--wait`` (D12), which accepted nothing:
    the other failures stay failures, and the verdict says so."""
    now = _now()
    failures = found.checks.failures
    items = list(found.checks.items)
    if found.changed and not waited:
        items = [Check("warn", c.label, f"{c.detail} (accepted with --force)", code=c.code, whole=c.whole)
                 if c.state == "fail" and c not in found.changed else c for c in items]
    facts = _facts(found, now)
    screen = Report(command="rollback", config=config_label, checks=_one_remedy(items), facts=facts,
                    sections=_sections(found, frozen=False, verbose=verbose, now=now, plan=False, facts=facts),
                    exit_code=ExitCode.RUNTIME_ERROR, verdict="")
    if found.not_accepted:
        took = f" (checks took {format_duration(document['duration_seconds'])})"
        return dataclasses.replace(screen, verdict=f"rollback refused: target.host is {_another(found)}; nothing "
                                                   f"changed{took}", exit_code=ExitCode.CONFIG_ERROR,
                                   next_note=f"point target.host at {_pointed(found)}, then roll back again",
                                   next=(dfr("rollback"),))
    if found.changed:
        during = "the wait" if waited else "the checks"
        return dataclasses.replace(
            screen, verdict=f"rollback refused: {count(len(found.changed), 'check')} got worse during {during}; "
                            "nothing changed",
            next_note="check again, and decide on what it finds now", next=(dfr("rollback"),))
    reason = options.reason or REASON_PLACEHOLDER
    # A script's line carries --yes and is confirmed; a person's asks the word in a terminal (rank 9).
    forced = (dataclasses.replace(dfr("rollback", "--apply", "--yes", "--force", "--reason", reason), confirmed=True)
              if script else dfr("rollback", "--apply", "--force", "--reason", reason))
    n = len(failures)
    accept = f"accept {'it' if n == 1 else f'all {n}'} on purpose"
    tail = command_lines(accept, (forced,), here="host", label="Or,", label_indent=0)
    note, then = "fix the items above, then check again", (dfr("rollback", "--dry-run"),)
    return dataclasses.replace(
        screen, verdict=f"rollback refused: {_count(n, 'check fails', 'checks fail')}; nothing changed",
        next_note=note, next=then, data={"text_tail": tail, "or_next": (accept, (forced,))})


def after_freeze(check: Check) -> Check:
    """A failed check as shown once the target is frozen: its remedy was a way to make it pass
    (start replication, wait, replay, verify, reload), and replication has stopped for good, so it
    says it was accepted, and no longer blocks. Records left unapplied can only be reviewed. A check
    about the target keeps its remedy: it still holds for the application's writes. The JSON report
    keeps the check as found."""
    if check.state != "fail":
        return check
    if check.label in _TARGET_CHECKS:
        return dataclasses.replace(check, state="warn")
    if check.code == "target_unsure":
        # Accepted, but where target.host points still matters for the application's writes.
        return Check("warn", check.label, f"{check.detail} (accepted with --force)", UNSURE_TARGET_ACTION,
                     check.commands, check.code, whole=check.whole)
    if check.label in _RECORD_CHECKS:
        return Check("warn", check.label, f"{check.detail} (accepted with --force)", REVIEW_NOTE,
                     (dfr("status", "--verbose"),), whole=check.whole)
    note = "; changes committed in DSQL after the freeze stay there" if check.label == "writes" else ""
    return Check("warn", check.label, f"{check.detail} (accepted with --force{note})", code=check.code,
                 whole=check.whole)


def _accepted(check: Check) -> bool:
    """A failed check --force accepted that needs nothing before the application writes: not the
    target's, not records to review, not a target the server could not name (``after_freeze``)."""
    return (check.state == "fail" and check.label not in _TARGET_CHECKS and check.label not in _RECORD_CHECKS
            and check.code != "target_unsure")


def _review(items: Sequence[Check]) -> list[Check]:
    """The records left unapplied, one after another, their remedy printed once with a command for
    each kind listed: dfr status --verbose names the holds' keys, dfr admin dlq the dead letters,
    dfr admin transactions the incomplete transactions. "dfr status --verbose" alone shows the
    dead letters only counted (the 2026-12-07 output review, finding F12)."""
    review = [c for c in items if c.action == REVIEW_NOTE and c.label in _RECORD_CHECKS]
    kinds = [label for label in _RECORD_CHECKS if any(c.label == label for c in review)]
    commands = tuple({"holds": dfr("status", "--verbose"), "dead letters": dlq_list_command(),
                      "transactions": transactions_show_command()}[label] for label in kinds)
    ordered = sorted(review, key=lambda c: _RECORD_CHECKS.index(c.label))
    return [dataclasses.replace(c, commands=commands) for c in ordered] + [c for c in items if c not in review]


@dataclass(frozen=True)
class _Groups:
    """The items of a frozen target's screen (``_after_freeze_groups``): ``needs`` with their
    remedies; ``accepted`` and ``noted`` as their sections show them, without remedies;
    ``as_json`` the items of both sections as the --json document gives them, each accepted one
    with its "(accepted with --force)", which the screen's heading says for them."""

    needs: list[Check]
    accepted: list[Check]
    noted: list[Check]
    as_json: list[Check]


def _after_freeze_groups(found: _Findings, failed: Sequence[Mapping[str, Any]]) -> _Groups:
    """The items of a frozen target's screen, in groups (finding F20): what needs a look before
    the application writes (the records to review first, then the target's settings, sequences
    and triggers, each with its remedy), then the checks --force accepted under a heading of
    their own without remedies (H31 keeps each one: several say what the application will not
    find on the target), then what the checks noted that needs nothing (a look without a remedy:
    an orphan DSQL has too). They were 21 items in a row, the to-dos among them; and an item
    without a remedy stood among the to-dos (the review of the K6 patch). Not the sequence-cache
    look once the advance is done: its remedy is a setting for it."""
    needs: list[Check] = []
    accepted: list[Check] = []
    noted: list[Check] = []
    accepted_json: list[Check] = []
    for check in found.checks.items:
        if check.state not in ("fail", "warn"):
            continue
        if check.state == "warn" and check.label == "sequences" and not failed:
            continue
        shown = after_freeze(check)
        if not _accepted(check) and (shown.action or shown.commands):
            needs.append(shown)
        elif check.state == "fail":
            note = " (changes committed in DSQL after the freeze stay there)" if check.label == "writes" else ""
            accepted.append(Check("warn", check.label, f"{check.detail}{note}", code=check.code, whole=check.whole))
            accepted_json.append(shown if _accepted(check) else
                                 dataclasses.replace(shown, detail=f"{check.detail} (accepted with --force)"))
        else:
            noted.append(shown)
    return _Groups(_review(needs), accepted, noted, accepted_json + noted)


ACCEPTED_HEADING = "accepted with --force (recorded with the rollback):"
NOTED_HEADING = "noted, nothing to do:"


def _accepted_lines(accepted: Sequence[Check], *, verbose: bool, heading: str = ACCEPTED_HEADING) -> list[str]:
    """Items without remedies under ``heading`` (the checks --force accepted, or those noted),
    laid out as items."""
    listed = Report(command="rollback", config="", checks=list(accepted), verdict=heading)
    return render_text(listed, verbose=verbose, title=False, more=False, show_next=False).split("\n")


def _number(value: Any) -> str:
    return f"{value:,}" if isinstance(value, int) and not isinstance(value, bool) else str(value)


def _action_text(action: Mapping[str, Any], now: Optional[datetime] = None) -> str:
    """One step done, without the names of _dfr_meta's tables (H31), its numbers and its counter
    written as the plan writes them (finding F26)."""
    kind = action["action"]
    target = action.get("target")
    if kind == "freeze replication":
        after = action.get("after")
        at = f" at {_moment(datetime.fromisoformat(after), now)}" if after else ""
        return f"replication frozen{at}" + (" (before this run)" if action.get("before") == "already frozen" else "")
    if kind == "count after freeze":
        numbers = {k: action.get(k) for k in ("holds", "dead_letters", "incomplete_transactions")}
        if all(isinstance(v, int) for v in numbers.values()):
            return f"at the freeze: {_at_freeze(numbers)}"  # type: ignore[arg-type]
        return f"at the freeze: {action.get('note')}"
    if kind == "trigger for a DBA":
        # A database dfr did not make: its owner's, not created as its definer (NC-68).
        return (f"trigger {target} left for {action['owner']}'s owner: {action.get('error') or 'not created'}"
                if action.get("owner") else f"trigger {target} left for a DBA")
    if kind.startswith("advance "):
        what = f"{_counter(kind.split(' ', 1)[1])} of {target}"
        if not action.get("ok"):
            return f"{what} not advanced: {action.get('error') or 'failed'}"
        return f"{what} advanced: {_number(action.get('before'))} → {_number(action.get('after'))}"
    if kind == "restore trigger":
        if not action.get("ok"):
            return f"trigger {target} not restored: {action.get('error') or 'failed'}"
        if action.get("taken"):
            return f"trigger {target} is {action.get('note')}"
        note = action.get("note")
        definer = note and note == _definer_note(action.get("before"), action.get("after"))
        return f"trigger {target} restored" + (f": {note}" if definer else "")
    if not action.get("ok"):
        return f"{kind} {target}: {action.get('error') or 'failed'}"
    change = ""
    if action.get("before") is not None or action.get("after") is not None:
        change = f": {action.get('before')} → {action.get('after')}"
    elif action.get("note"):
        change = f": {action['note']}"
    return f"{kind} {target}{change}"


def _statement_lines(statement: str, *, width: int = 76) -> list[str]:
    """A SQL statement at indent 2, wrapped at 4 at the spaces outside its quotes (a string
    literal, a quoted name), so that each line fits ``width`` and the lines pasted into a SQL
    client are the same statement. A word longer than the line stays whole."""
    words: list[str] = []
    word, quote = "", ""
    for char in statement:
        if quote:
            quote = "" if char == quote else quote
        elif char in "'\"`":
            quote = char
        elif char == " ":
            words.append(word)
            word = ""
            continue
        word += char
    words.append(word)
    lines, line = [], "  "
    for word in (w for w in words if w):
        if line.strip() and len(line) + 1 + len(word) > width:
            lines.append(line)
            line = "    "
        line += word if not line.strip() else f" {word}"
    lines.append(line)
    return lines


def _action_lines(actions: Sequence[Mapping[str, Any]], now: Optional[datetime] = None) -> list[str]:
    lines = []
    for action in actions:
        mark = "✓" if action.get("ok") else "✗"
        lines += prose_lines(_action_text(action, now), indent=0, hang=4, width=76, lead=f"  {mark} ")
    return lines


def _pointed(found: _Findings) -> str:
    """What target.host is to name when it named another database (NC-68)."""
    return f"{found.existing}'s writer endpoint" if found.existing else "the clone"


def _point_step(existing: Optional[str], then: str) -> str:
    """next:'s label when target.host names another database: ``point target.host at the clone,
    then check again``; a database dfr did not make by its name, with ``'s writer endpoint`` while
    the label fits its line (a next: label never wraps)."""
    if not existing:
        return f"point target.host at the clone, then {then}"
    for named in (f"{existing}'s writer endpoint", existing, "its writer endpoint"):
        label = f"point target.host at {named}, then {then}"
        if cells(f"next: [host] {label}:") <= WIDTH:
            return label
    return label


def _target_item(cfg: ReplicatorConfig, existing: Optional[str] = None) -> Check:
    """What the application's database still needs before it takes the load (H31). ``existing``:
    a database dfr did not make (default ``target.existing``), its owner's to check (NC-68)."""
    from ..startup import _made_by_clone

    host = cfg.target.host
    existing = existing or cfg.target.existing
    if existing:
        return Check("warn", "target", f"{existing}: target.existing: dfr changed none of its settings; before it "
                     "takes the load, check deletion protection, backups, readers and monitoring with its owner "
                     "(runbook, Rolling back to Aurora)")
    if _made_by_clone(cfg):
        text = (f"{host}: deletion protection is on (dfr setup clone); before it takes the load: backup retention, "
                "readers, monitoring (runbook, Rolling back to Aurora)")
    else:
        text = (f"{host}: before it takes the load: deletion protection, backup retention, readers, monitoring "
                "(runbook, Rolling back to Aurora)")
    return Check("warn", "target", text)


# After --apply: the order the target item says, replication kept off at boot first (it was
# "point the application at the target, make it production-ready, then keep run off at boot",
# the item's order backwards, and its one command for the step named last; finding F18).
APPLIED_NOTE = ("keep replication off at boot, make the target production-ready (the target item above), "
                "then point the application at it")


def _applied_screen(cfg: ReplicatorConfig, options: CutbackOptions, found: _Findings, document: Mapping[str, Any],
                    state: lease.LeaseState, config_label: str, *, verbose: bool) -> Report:
    """After --apply: done (H31: the verdict, what the application's database still needs, what
    --force accepted, ``dfr stop --disable``), or a step failed. What needs a look before the
    application writes comes first; the checks --force accepted follow under their own heading,
    then what the checks noted (``_after_freeze_groups``). With --verbose, the steps, the
    rollback's own record (who froze it, at what moment, and why), then the trust report's facts
    (finding F14), each under its heading: the trust report held who and why as well (the review
    of the K6 patch). Aligned as one block, so that the two read as one table."""
    now = _now()
    failed = [a for a in found.actions if not a.get("ok")]
    groups = _after_freeze_groups(found, failed)
    needs = groups.needs
    recorded: list[Fact] = []
    freeze = next((a for a in found.actions if a["action"] == "freeze replication"), None)
    if freeze is not None:
        # "frozen  replication frozen at 01:32:52 UTC by dba on i-0abc (pid\n 1)" said it twice,
        # with the pid of a process that has ended (finding F24).
        at = freeze.get("after")
        recorded.append(Fact("frozen", (f"at {_moment(datetime.fromisoformat(at), now)}" if at else "before this run")
                             + (f" by {freeze_owner(freeze.get('by'))}" if freeze.get("by") else "")))
    if options.reason:
        recorded.append(Fact("reason", options.reason))
    trusted = _trust_facts(found.trust, now)
    facts = recorded + trusted
    sections: list[tuple[str, list[str]]] = []
    if groups.accepted:
        sections.append(("", _accepted_lines(groups.accepted, verbose=verbose)))
    if groups.noted:
        sections.append(("", _accepted_lines(groups.noted, verbose=verbose, heading=NOTED_HEADING)))
    dba = [a for a in found.actions if a["action"] == "trigger for a DBA"]
    if dba:
        # A database dfr did not make: its owner's (NC-68), within the 76 columns.
        who = "its owner" if found.existing else "a DBA"
        sections.append((f"for {who}: create each as its definer, before the application writes:",
                         [line for a in dba for line in _statement_lines(a["note"])]))
    steps = ("steps:" if failed else "done:", _action_lines(found.actions, now))
    if verbose:
        width = max((len(fact.label) for fact in facts), default=0)
        sections.append(steps)
        if recorded:
            sections.append(("recorded with the rollback:", _fact_lines(recorded, width=width)))
        if trusted:
            sections.append(("trust report:", _fact_lines(trusted, width=width)))
    data = {"accepted_json": groups.as_json}
    if failed:
        items = [*[Check("fail", "step", _action_text(a, now)) for a in failed], *_one_remedy(needs)]
        return Report(command="rollback", config=config_label, checks=items, facts=facts, sections=sections,
                      verdict=f"rollback not finished: {count(len(failed), 'step')} failed; replication stays frozen",
                      next_note=f"fix the cause, then {FINISH_NOTE}", next=(dfr("rollback"),),
                      exit_code=ExitCode.RUNTIME_ERROR, data=data)
    forced = f" (--force: {count(len(found.checks.failures), 'check')} accepted)" if document.get("forced") else ""
    return Report(command="rollback", config=config_label, checks=[_target_item(cfg, found.existing),
                                                                   *_one_remedy(needs)],
                  facts=facts, sections=sections,
                  verdict=f"rollback complete{forced}: the target is the application's database now",
                  next_note=APPLIED_NOTE, next=(stop_command(disable=True),), exit_code=ExitCode.OK, data=data)
