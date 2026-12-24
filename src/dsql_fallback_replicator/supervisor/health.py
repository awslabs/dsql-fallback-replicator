# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The verdict: is it safe to roll back now? (requirements 21-1~4; design §9.2).

``evaluate`` is a pure function of the ``status_cache`` document (design §9.1) and the
retention headroom, so ``run`` (for transition logs and SNS) and ``status`` give the same
answer. Rules are checked top down; every matching rule is reported, the first one decides.
Both bring the per-shard lag up to date with the checkpoint rows first (``current_shard_lags``).
Notes (``table_warnings``, ``dry_run_overdue``) are listed with the verdict READY: they do not
lower it. Within DEGRADED, the reasons that mean a rollback now would lose or cannot vouch for
data come first (``DEGRADED_FIRST``): status shows five reasons, and a mismatch listed after lag, holds and
dead letters fell under "… more" and left no trace on the screen.

A frozen target is a mode, not one reason among others (D95): it is reported alone. Every
other rule is about replication, and their actions (start replication, snapshot, verify, a rollback dry
run, replay dead letters) are refused on a frozen target or would replay DSQL over the application's writes.
The one thing still to do there is to finish a ``rollback --apply`` that stopped after the freeze
(``status`` adds the newest apply as ``rollback``): that comes first, as its own reason.
``run`` never evaluates a frozen document: it writes ``frozen_at: null`` and stops at the freeze.

The target's identity (D5) is ``status``'s own block (``target``: the state, code and text of
``target.identity.compare``), read now; run's document has none, and its verdict never has these
two reasons. The rollback decides on the same comparison: another cluster is refused even with
``--force`` (``target_changed``, BROKEN), one the server cannot name until ``--force``
(``target_unsure``, DEGRADED), so neither is READY's "safe to roll back".

Nor is a table with no verification result yet (``not_verified``, DEGRADED): the first round, or a
reload, a checkpoint reset or a purge since its match. The rollback refuses each one, so status says
so too (the live test of 2026-12-25: READY, and two seconds later ``6 tables are not verified yet``).
A later round over tables that matched is no reason. It is the plan, not a fault, so it is not told:
``Assessment.told`` is the assessment run's notices, log level and ``VerdictLevel`` go by.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, Optional

from .. import eta
from ..cli.output import count as _count, format_duration
from ..config.digest import touches_init
from ..host import readable_owner
from ..runnable import (
    Command,
    activity_command,
    after_config_change,
    check_command,
    config_show,
    dfr,
    dlq_list_command,
    logs_command,
    rebuild_after_stream_replaced_commands,
    return_to_dsql_steps,
    run_command,
    shell_sql,
    start_commands,
    stop_command,
    tables_command,
    transactions_show_command,
)
from ..sentinel import last_fatal_at

if TYPE_CHECKING:
    from ..source.retention import ShardProgress


class Verdict(str, Enum):
    READY = "READY"
    DEGRADED = "DEGRADED"
    BROKEN = "BROKEN"
    FROZEN = "FROZEN"

    @property
    def rank(self) -> int:
        return {"READY": 0, "DEGRADED": 1, "BROKEN": 2, "FROZEN": 3}[self.value]


@dataclass(frozen=True)
class Reason:
    verdict: Verdict
    code: str
    message: str


@dataclass(frozen=True)
class Thresholds:
    lag_seconds: float = 5.0            # rollback.lag_threshold_seconds
    dlq_count: int = 10                 # policy.dlq_threshold.count
    dry_run_days: int = 30              # rollback.dry_run_reminder_days
    warnings_grace_days: int = 30       # table warnings degrade only this long after the first run
    verify_stale_hours: int = 24
    hold_seconds: float = 120.0         # a hold younger than this is a value on its way, not a reason
    verify_down_seconds: float = 600.0  # continuous verification down this long, or restarted this often:
    verify_restarts: int = 3


@dataclass(frozen=True)
class Assessment:
    verdict: Verdict
    reasons: tuple[Reason, ...]

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(r.code for r in self.reasons)

    @property
    def told(self) -> "Assessment":
        """This assessment without the reasons that are part of the plan (``PLANNED``): what run
        tells people of (SNS, a log level, the ``VerdictLevel`` metric an alarm watches). The first
        round of verification is hours of ``not_verified`` on a large database, and no news."""
        reasons = tuple(r for r in self.reasons if r.code not in PLANNED)
        if len(reasons) == len(self.reasons):
            return self
        return Assessment(max((r.verdict for r in reasons), key=lambda v: v.rank, default=Verdict.READY), reasons)


# The reasons no one is told of (``Assessment.told``): they end by themselves, as planned.
PLANNED = frozenset({"not_verified"})


# What to do about each reason: status --json's ``action`` (and ``note``) of each reason, with the
# commands of ``COMMANDS``, and run's SNS notices, which print the note, then each command on a
# line of its own. The status screen says its own one-line label instead (status_cmd.STEPS, the
# 2026-12-18 redesign) over the first of these commands. Here rather than in cli/status_cmd.py,
# which imports run's jobs. The notes are prose: a command an operator copies is a line of its
# own, never inside a sentence. Each says what to do in 1 line, at most 2 at text column 20 (V2-10
# c of the 2026-12-09 visual style v2): the explanation is the cited guide's
# (tests/unit/test_health_notes.py measures them).
ACTIONS: dict[str, str] = {
    # On a frozen target every command that replicates is refused; lifting the freeze is part of a
    # new migration, not a fix: the commands are the first half of that recipe.
    # Nothing to do while the application uses it: the commands only once it is back on DSQL.
    "frozen": "only once the application is back on DSQL (runbook, Returning to DSQL after a rollback)",
    "cutback_unfinished": "finish it before the application writes: it shows what is left, then asks; completed "
                          "steps are skipped",
    "process_down": "start it, then see what the replicator logs",
    # With the sentinel there, the replicator exits 3 at once: the start clears it (S30), after
    # showing the last error. commands_for puts in the time of the last fatal exit, from which the
    # journal has the error.
    "sentinel": "fix the error the replicator's log shows, then start replication (the start clears the restart stop)",
    # The admin shell makes the new stream (the script passes over the failed one; dfr-run shows it,
    # then asks); then the host's commands, written as everywhere else they are printed. The tag
    # says where: not "in the admin shell" again (the 2026-12-07 output review, finding S3).
    "stream_failed": "create a new CDC stream, then take it on this host (runbook, CDC stream FAILED)",
    "incomplete_tx": "see which transactions miss records",
    "dlq_threshold": "see the dead letters",
    "canary_stalled": "see what the replicator logs, and check the Kinesis stream",
    "record_balance": "a replicator bug: keep the logs and report it",
    "infeasible": "see which tables and why",
    # Which tables the expired records touched is not known: all of them. The replicator stopped
    # with exit 2, which systemd does not restart: started again before the resync.
    # Which changes expired is not known (the runbook says it): every table. Two lines at column 20.
    "headroom_expired": "start replication from the oldest record, then reload every table (runbook, Kinesis "
                        "retention exceeded)",
    "headroom_critical": "start replication now, or fix what stops it",
    "canary_lag": "wait for the lag to drop before a rollback",
    # During a DSQL outage, the usual reason to roll back, this is expected and the role is fine:
    # the decision is then made on the shard lag. Otherwise source.database_role's DSQL access. The
    # runbook's canary writer section says both, so the note cites it (it cited the rollback's
    # section, which has no word of the role: the 2026-12-09 review of the visual style v2, F3).
    "canary_writer": "expected while DSQL is down: decide on the shard lag (runbook, Canary writer)",
    "canary_unmeasured": "wait for the first canary; if it never comes, see the runbook (Changes not flowing)",
    "shard_behind": "wait for the shard to catch up before a rollback",
    "columns_not_replicated": "add the columns to the target, then have the replicator take the new mapping and "
                              "reload the tables",
    # Not "resolves when the other record arrives": a value DSQL accepted twice (it lacks the
    # target's UNIQUE, or the target's collation equates the values) is freed by no change on its
    # way and is dead-lettered after the timeout. The age usually tells them apart: --verbose's holds
    # say it (status_cmd._HOLD_GUIDANCE).
    "hold": "wait a few minutes; for one that stays, see the holds",
    "dlq_pending": "see the dead letters",
    "unmapped_new": "create it on the target, then have the replicator take the new mapping and load the table",
    # The error code is in the reason; DSQL retries the record and resumes by itself once fixed.
    "stream_impaired": "fix what the error code names; DSQL resumes by itself (runbook, CDC stream IMPAIRED)",
    # Its command compares the tables again (verify asks nothing): "see the differences" named
    # differences nothing on the screen had shown (re-test P-13).
    "verify_mismatch": "compare again",
    # Continuous verification compares them; with it off, commands_for and action_for say verify.
    "not_verified": "wait until every table is compared",
    # With continuous verification off this is the only way to verify.
    "verify_stale": "verify them while DSQL is up",
    # What to do with what the command shows (the 2026-12-07 output review, finding S17).
    "verify_failing": "run it for this table to see the whole error; fix that, then run it again",
    "verify_incomplete": "make its target key map back to DSQL keys, or look for extra rows by hand (runbook, "
                         "Verification)",
    # dfr start restarts a running replicator only when its configuration changed (S8): after a fix
    # outside the configuration, stop it first (a few seconds without replication either way).
    "verify_down": "see why it stops; once fixed, restart replication: stop it, then start it",
    "dry_run_overdue": "rehearse the rollback: it asks nothing and records the dry run, changing nothing else",
    "table_warnings": "see them",
    # The runbook's guidance (LWW skip ratio), and the log that shows a reset or a replay on this
    # host: status --verbose has nothing about it (the 2026-12-07 output review, finding S17).
    "lww_anomaly": "expected after a checkpoint reset or replay; else look for another replicator (runbook, LWW "
                   "skip ratio)",
    "inactive_slots": "they keep WAL on the target: drop each once the forward CDC is gone",
    "headroom_low": "start replication soon, or fix what stops it",
    "status_stale": "see what the replicator logs for failing jobs",
    # Lifted to next: by status (the 2026-12-07 output review, finding S18): a wait follows it, which
    # ends by itself at READY (batch B's review, B-C4; --watch holds the terminal until Ctrl-C).
    "starting": "it judges replication within a minute; wait until it is READY",
    "baseline_not_loaded": "load them (replication keeps running)",
    "resync_running": "wait until it ends and status says READY",
    "resync_unfinished": "run it again (it resumes when that is still correct)",
    "resync_required": "rebuild the target from DSQL (runbook, Returning to DSQL after a rollback)",
    "config_not_applied": "the replicator applies it when it restarts",
    # rollback --apply refuses another cluster even with --force: the fix is target.host (D5).
    "target_changed": "rollback refuses it even with --force: see what target.host says and which file sets it",
    # The server cannot say which cluster it is: rollback --apply refuses it until a person accepts it.
    "target_unsure": "rollback refuses it until accepted with --force: check where target.host points and "
                     "which file sets it",
}

# The commands of each reason, as printed; commands_for fills in what the document knows.
COMMANDS: dict[str, tuple[Command, ...]] = {
    "frozen": return_to_dsql_steps(unfrozen_at=None),
    # In a terminal it shows what is left of the apply and offers to finish it (D36).
    "cutback_unfinished": (dfr("rollback"),),
    "process_down": (dfr("start"), logs_command()),
    "sentinel": (logs_command(), *start_commands()),
    "stream_failed": (run_command("stream"), *rebuild_after_stream_replaced_commands()),
    "incomplete_tx": (transactions_show_command(),),
    "dlq_threshold": (dlq_list_command(),),
    "canary_stalled": (logs_command(errors=True), dfr("status", "--verbose")),
    "record_balance": (logs_command(errors=True),),
    "infeasible": (tables_command(),),
    "headroom_expired": (dfr("admin", "checkpoint", "reset", "--all", "--to", "oldest"), dfr("start"),
                         dfr("admin", "resync", "--all")),
    "headroom_critical": (dfr("start"), logs_command(errors=True)),
    "canary_lag": (),
    "canary_writer": (dfr("status", "--verbose"),),
    "canary_unmeasured": (),
    "shard_behind": (dfr("status", "--verbose"),),
    "columns_not_replicated": (dfr("admin", "mapping", "refresh"), dfr("admin", "resync", "--tables", "<table>")),
    "hold": (dfr("status", "--verbose"),),
    "dlq_pending": (dlq_list_command(),),
    "unmapped_new": (dfr("admin", "mapping", "refresh"), dfr("admin", "resync", "--tables", "<table>")),
    "stream_impaired": (),
    "verify_mismatch": (dfr("verify", "--tables", "<table>"),),
    "not_verified": (dfr("status", "--wait"),),
    "verify_stale": (dfr("verify"),),
    "verify_failing": (dfr("verify", "--tables", "<table>"),),
    "verify_incomplete": (),
    "verify_down": (logs_command(errors=True), stop_command(), dfr("start")),
    "dry_run_overdue": (dfr("rollback", "--dry-run"),),
    "table_warnings": (tables_command(every=True),),
    "lww_anomaly": (activity_command(),),
    "inactive_slots": (shell_sql("SELECT pg_drop_replication_slot('<name>')", write=True),),
    "headroom_low": (dfr("start"), logs_command(errors=True)),
    "status_stale": (logs_command(errors=True),),
    "starting": (dfr("status", "--wait"),),
    "baseline_not_loaded": (dfr("admin", "resync", "--all"),),
    "resync_running": (dfr("status", "--wait", "--timeout", "24h"),),
    "resync_unfinished": (dfr("admin", "resync", "--tables", "<table>"),),
    "resync_required": (dfr("admin", "resync", "--all"),),
    "config_not_applied": (dfr("start"),),
    "target_changed": (config_show("target.host"),),
    "target_unsure": (config_show("target.host"),),
}


def _tables(code: str, doc: Mapping[str, Any]) -> list[str]:
    """The tables a reason's commands name, from the document."""
    if code == "verify_mismatch":
        return [str(t) for t in _get(doc, "verify.mismatching_tables") or []]
    if code == "verify_failing":
        return sorted(_get(doc, "verify.failing_tables") or {})
    if code == "columns_not_replicated":
        return sorted(_get(doc, "tables.columns_not_replicated") or {})
    if code == "unmapped_new":
        return [str(t) for t in _get(doc, "tables.unmapped_new_tables") or []]
    if code == "resync_unfinished":
        return [str(row["table"]) for row in _get(doc, "resync.unfinished") or []
                if isinstance(row, Mapping) and row.get("table")]
    return []


# The notes that refer to what their reason counts, as (one, many): said in agreement with the
# message's count, as output.count says the message (X15; the 2026-12-07 output review: under "2
# tables exist in DSQL but are not replicated" the note said "create it ... and load the table").
# ACTIONS keeps the form of one where the code's message most often counts one.
_COUNTED: dict[str, tuple[str, str]] = {
    "unmapped_new": (ACTIONS["unmapped_new"],
                     "create them on the target, then have the replicator take the new mapping and load the "
                     "tables"),
    "inactive_slots": ("it keeps WAL on the target: drop it once the forward CDC is gone", ACTIONS["inactive_slots"]),
    "verify_failing": (ACTIONS["verify_failing"],
                       "run it for these tables to see each whole error; fix those, then run it again"),
    "verify_incomplete": (ACTIONS["verify_incomplete"],
                          "make their target keys map back to DSQL keys, or look for extra rows by hand (runbook, "
                          "Verification)"),
}


def _counted(code: str, doc: Mapping[str, Any]) -> int:
    """How many the message of ``code`` counts (``_COUNTED``): tables, or replication slots."""
    if code == "unmapped_new":
        return int(_get(doc, "tables.unmapped_new", 0) or 0)
    if code == "inactive_slots":
        return len(_get(doc, "aurora.inactive_slots") or [])
    if code == "verify_failing":
        return len(_get(doc, "verify.failing_tables") or {})
    return int(_get(doc, "verify.extra_rows_not_checked_count", 0) or 0) or len(
        _get(doc, "verify.extra_rows_not_checked") or {})


def _columns_note(doc: Mapping[str, Any]) -> str:
    """columns_not_replicated's note, with its columns and tables counted as the message counts them."""
    dropped = _get(doc, "tables.columns_not_replicated") or {}
    columns = sum(len(names) for names in dropped.values())
    return (f"add the {'column' if columns == 1 else 'columns'} to the target, then have the replicator take the "
            f"new mapping and reload the {'table' if len(dropped) == 1 else 'tables'}")


def inactive_slots_note(number: int, existing: str) -> str:
    """The inactive slots' note on a database others use (target.existing, NC-33): its owner's."""
    if number == 1:
        return f"it keeps WAL on {existing}: ask its owner whether it is still used"
    return f"they keep WAL on {existing}: ask its owner whether each is still used"


def action_for(code: str, doc: Mapping[str, Any], *, existing: Optional[str] = None) -> Optional[str]:
    """The note of ``code``: what to do, in prose, said before its commands (``commands_for``),
    with what the document knows filled in, in agreement with the count of its message. None for a
    code without one. ``existing`` (target.existing, from the configuration): the inactive slots
    are the database owner's."""
    if code == "inactive_slots" and existing:
        return inactive_slots_note(_counted(code, doc), existing)
    if code == "process_down":
        return _process_down(doc)[0]
    if code == "config_not_applied":
        return _config_change(doc)[0]
    if code == "not_verified" and _get(doc, "verify.enabled") is False:
        return "verify them while DSQL is up"
    if code in ("headroom_critical", "headroom_low") and _get(doc, "process.alive"):
        return "replication is behind: see what slows it"
    if code in _COUNTED:
        one, many = _COUNTED[code]
        number = _counted(code, doc)
        return ACTIONS[code] if number == 0 else one if number == 1 else many    # 0: a document without them
    if code == "columns_not_replicated" and _get(doc, "tables.columns_not_replicated"):
        return _columns_note(doc)
    return ACTIONS.get(code)


def commands_for(code: str, doc: Mapping[str, Any], *, existing: Optional[str] = None) -> tuple[Command, ...]:
    """``COMMANDS[code]`` with what the document knows filled in: the tables, the slots to drop, the
    time the journal has the error from. An operator copies the commands; a placeholder there is
    one more lookup. None carries its confirmation (S4): each asks in a terminal. ``existing``
    (target.existing): no slot is dropped on a database others use."""
    if code == "inactive_slots" and existing:
        return ()
    if code == "process_down":
        return _process_down(doc)[1]
    if code == "config_not_applied":
        return _config_change(doc)[1]
    if code == "not_verified" and _get(doc, "verify.enabled") is False:
        return (dfr("verify"),)
    commands = COMMANDS.get(code, ())
    if code in ("headroom_critical", "headroom_low"):
        if _get(doc, "process.alive"):
            return (logs_command(errors=True), dfr("status", "--verbose"))
        return (*start_commands(), logs_command(errors=True))
    if code == "sentinel":
        since = last_fatal_at(str(_get(doc, "sentinel_detail") or ""))
        return (logs_command(since=since), *commands[1:]) if since else commands
    if code == "inactive_slots":
        slots = [str(s) for s in _get(doc, "aurora.inactive_slots") or [] if _SLOT.fullmatch(str(s))]
        if slots:
            return tuple(shell_sql(f"SELECT pg_drop_replication_slot('{slot}')", write=True) for slot in slots[:3])
        return commands
    names = _tables(code, doc)
    if names:
        return tuple(dfr(*_with_tables(_WORDS[c.text], names[:20])) for c in commands)
    return commands


# A --tables value no longer than this fits on a command's continuation line (indent 6, then
# " \", within 76 columns): more tables go under another --tables, which the commands take too.
_TABLES_WIDTH = 66


def _with_tables(words: tuple[str, ...], names: list[str]) -> list[str]:
    """``words`` with ``--tables <table>`` filled in: the names comma-separated, as few
    ``--tables`` as keep each list within a line. Twenty names of 30 characters made one word of
    600 columns."""
    filled: list[str] = []
    for word in words:
        if word != "<table>":
            filled.append(word)
            continue
        flag = filled.pop()
        groups = [names[0]]
        for name in names[1:]:
            if len(groups[-1]) + 1 + len(name) > _TABLES_WIDTH:
                groups.append(name)
            else:
                groups[-1] += f",{name}"
        for group in groups:
            filled += [flag, group]
    return filled


_SLOT = re.compile(r"[A-Za-z0-9_]+")        # a replication slot's name: nothing in it to quote
# The words of the commands that name tables, to build them again with the names (quoted by dfr()).
_WORDS = {dfr(*words).text: words for words in (("verify", "--tables", "<table>"),
                                                ("admin", "resync", "--tables", "<table>"),
                                                ("admin", "mapping", "refresh"))}


# How process_down's note opens after a stop systemd does not restart (exit 2): status lifts the
# stop and its cause from it into a row of its own (status_cmd), so both use this one text.
STOPPED_WITH_EXIT = "the replicator stopped with exit "


# The exits systemd does not restart (deploy/dsql-fallback-replicator.service:
# RestartPreventExitStatus=2 3 4; any other failure is restarted, a clean stop never).
_NOT_RESTARTED = (2, 3, 4)


def stopped_at(doc: Mapping[str, Any]) -> Optional[datetime]:
    """When the service was stopped on purpose (``dfr stop``: its unit is inactive after a clean
    end, by the time systemd gives it, as bare dfr's ``stopped: replication is off (since …)``);
    None for a crash, a failure, a unit systemd restarts, one systemd keeps no time of (since the
    host's start) and a host without systemd. The ``service`` block is the service's unit: a
    rehearsal's status has none that is its own (``status_cmd.assemble``)."""
    unit = _own_unit(doc)
    if unit is None or unit.get("active") != "inactive" or unit.get("result") not in (None, "", "success"):
        return None
    return None if unit.get("exit_code") in _NOT_RESTARTED else _parse_time(unit.get("since"))


def stays_stopped(doc: Mapping[str, Any]) -> bool:
    """Whether nothing starts replication again by itself, so that no wait helps: stopped on purpose
    (``stopped_at``), off at boot too, or ended with an exit systemd does not restart. False while
    systemd restarts it, and when it cannot be told (no systemd, a unit of which systemd has no time
    yet and which starts at boot)."""
    unit = _own_unit(doc)
    if unit is None or _get(doc, "process.alive"):
        return False
    if unit.get("active") == "failed":
        return unit.get("exit_code") in _NOT_RESTARTED
    return unit.get("active") == "inactive" and (stopped_at(doc) is not None or unit.get("enabled") == "disabled"
                                                 or unit.get("exit_code") in _NOT_RESTARTED)


def _own_unit(doc: Mapping[str, Any]) -> Optional[Mapping[str, Any]]:
    """The ``service`` block when it is this configuration's unit and systemd has it."""
    unit = _get(doc, "service")
    if not isinstance(unit, Mapping) or unit.get("load") != "loaded" or unit.get("other_config"):
        return None
    return unit


def _process_down(doc: Mapping[str, Any]) -> tuple[str, tuple[Command, ...]]:
    """What to do when replication is not running depends on how its unit stopped: the ``service``
    block status adds from systemd, and the ``last_run`` line of the activity log. Without systemd
    (a workstation), start it and see its log."""
    if _get(doc, "sentinel", False):
        return "start it: the start clears the restart stop, after showing the last error", start_commands()
    unit = _get(doc, "service")
    if not isinstance(unit, Mapping) or unit.get("load") != "loaded":
        return ACTIONS["process_down"], COMMANDS["process_down"]
    active, sub = unit.get("active"), str(unit.get("sub") or "")
    if active == "activating" and sub.startswith("auto-restart"):
        return "systemd restarts it after a crash; see why it stops", (logs_command(errors=True),)
    if active in ("active", "activating", "reloading"):
        # Not "holds no lease": internal words an operator cannot act on (the 2026-12-07 output
        # review, finding S24).
        return ("the service is up, but replication has not started yet: see what the replicator logs",
                (logs_command(errors=True),))
    if unit.get("exit_code") == 2:
        when = _clock(_parse_time(unit.get("exited_at")))
        error = " ".join(str(_get(doc, "last_run.error") or "").split())
        why = f": {error[:120]}" if error else ""
        return (f"{STOPPED_WITH_EXIT}2{f' at {when}' if when else ''}{why}; see what stops it, then start it",
                (check_command(), dfr("start")))
    if unit.get("enabled") == "disabled":
        return "replication is off and does not start at boot: start it only on purpose", (dfr("start"),)
    if unit.get("exited_at") is None and not _get(doc, "last_run"):
        return "replication was never started: start it (it checks first)", (dfr("start"),)
    return "start it (it checks first); the replicator's log says why it stopped", (dfr("start"), logs_command(errors=True))


def _config_change(doc: Mapping[str, Any]) -> tuple[str, tuple[Command, ...]]:
    """The note and commands when the files changed since the replicator loaded them
    (``config.changed``): an init first when the change is one init checks, then the restart."""
    changed = [str(s) for s in _get(doc, "config.changed") or []]
    note, commands = after_config_change(init_section=touches_init(changed), phase="active", started=True)
    if changed:
        note = note.replace("the change", f"the {', '.join(changed)}", 1)
    return note, commands


def _clock(moment: Optional[datetime], now: Optional[datetime] = None) -> Optional[str]:
    """``05:12 UTC`` on the day of ``now``, ``2026-12-01 05:12 UTC`` otherwise."""
    if moment is None:
        return None
    moment = moment.astimezone(timezone.utc) if moment.tzinfo else moment.replace(tzinfo=timezone.utc)
    if now is not None and moment.date() == now.astimezone(timezone.utc).date():
        return f"{moment:%H:%M} UTC"
    return f"{moment:%Y-%m-%d %H:%M} UTC"


def _get(doc: Mapping[str, Any], path: str, default: Any = None) -> Any:
    value: Any = doc
    for part in path.split("."):
        if not isinstance(value, Mapping) or part not in value:
            return default
        value = value[part]
    return value


def _parse_time(value: Any) -> Optional[datetime]:
    """An ISO time of the document, in UTC when it has no zone; None for none or a bad one."""
    moment: Optional[datetime] = None
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str) and value:
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            return None
    if moment is not None and moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment


def current_shard_lags(measured: Mapping[str, int], measured_at: Optional[datetime],
                       shards: Mapping[str, "ShardProgress"]) -> dict[str, int]:
    """Each shard's last ``MillisBehindLatest`` brought up to date with checkpoint rows read later.

    ``measured`` is what each reader saw on its last ``GetRecords`` no later than ``measured_at``.
    ``status`` shows the figures of a document written up to a minute ago, and every reader that
    reached the tip since or read its shard to the end has committed it in the checkpoint:

    - a ``caught_up_at`` after ``measured_at`` comes from a response at the tip that is newer than
      the figure (everything that arrived before it is applied): 0;
    - a closed shard has nothing left to read and does not count. A shard no reader had reached
      when the figures were taken takes the figure of its closed parents instead: the records that
      arrived after the split are in it, so the backlog stays visible until it is measured itself.

    A closed shard none of whose children the checkpoint lists yet (``discover`` adds them within
    a minute) keeps its figure: the records after the split are not visible anywhere else.
    Shards the checkpoint does not know keep their figure; shards without any figure are left out.
    Each shard's figure is computed once (reshard histories with merges share ancestors), without
    recursion (a long history has many generations)."""
    known: dict[str, Optional[int]] = {}

    def own(shard_id: str) -> tuple[bool, Optional[int]]:
        """The shard's figure when it does not depend on its parents."""
        state = shards.get(shard_id)
        if (state is not None and measured_at is not None and state.caught_up_at is not None
                and state.caught_up_at > measured_at):
            return True, 0
        if shard_id in measured:
            return True, measured[shard_id]
        return state is None, None

    def closed_parents(shard_id: str) -> list[str]:
        return [p for p in shards[shard_id].parent_shard_ids if p in shards and shards[p].closed]

    def figure(start: str) -> Optional[int]:
        pending, open_ = [(start, False)], set()        # open_: on the path (a cycle counts as none)
        while pending:
            shard_id, expanded = pending.pop()
            if shard_id in known:
                continue
            done, value = own(shard_id)
            if done:
                known[shard_id] = value
            elif not expanded:
                open_.add(shard_id)
                pending.append((shard_id, True))
                pending += [(p, False) for p in closed_parents(shard_id) if p not in known and p not in open_]
            else:
                open_.discard(shard_id)
                known[shard_id] = max((v for v in (known.get(p) for p in closed_parents(shard_id)) if v is not None),
                                      default=None)
        return known.get(start)

    with_children = {p for state in shards.values() for p in state.parent_shard_ids}
    current: dict[str, int] = {}
    for shard_id in sorted(set(measured) | set(shards)):
        state = shards.get(shard_id)
        value = None if state is not None and state.closed and shard_id in with_children else figure(shard_id)
        if value is not None:
            current[shard_id] = value
    return current


def canary_waits_in_backlog(doc: Mapping[str, Any], thresholds: Thresholds) -> bool:
    """A canary that has not arrived while changes are being applied and a shard is behind is
    waiting in the backlog (lag: DEGRADED), it is not lost (D71). Nothing applied in the last
    minute, or every shard current and the canary still missing: changes are not flowing.

    Judged with the figures of one moment: ``lag.canary_in_backlog`` when the document has it
    (``run`` and ``status`` record it next to the canary flag of the same moment, before
    ``status`` brings the shard lag up to date, D86), else from the document's figures."""
    recorded = _get(doc, "lag.canary_in_backlog")
    if isinstance(recorded, bool):
        return recorded
    behind = _get(doc, "lag.max_millis_behind")
    applied = int(_get(doc, "throughput.rows_1m", 0) or 0)
    return applied > 0 and behind is not None and behind > thresholds.lag_seconds * 1000


def canary_stalled(doc: Mapping[str, Any], thresholds: Thresholds) -> bool:
    """``canary_stalled`` as a verdict and a metric: the canary is missing and it is not the backlog."""
    return bool(_get(doc, "lag.canary_stalled", False)) and not canary_waits_in_backlog(doc, thresholds)


def evaluate(doc: Mapping[str, Any], *, now: datetime, thresholds: Thresholds = Thresholds(),
             headroom: Optional[timedelta] = None, retention: Optional[timedelta] = None,
             first_run_at: Optional[datetime] = None) -> Assessment:
    reasons: list[Reason] = []

    def add(verdict: Verdict, code: str, message: str) -> None:
        reasons.append(Reason(verdict, code, message))

    broken, degraded = Verdict.BROKEN, Verdict.DEGRADED
    # A note is listed without lowering the verdict: it needs reading once, not fixing before a
    # rollback (D107). As DEGRADED it kept new fallbacks from READY for their first month.
    note = Verdict.READY

    if _get(doc, "frozen_at"):
        frozen = Reason(Verdict.FROZEN, "frozen", _frozen_message(doc))
        if _get(doc, "cutback.started_at") and not _get(doc, "cutback.finished_at"):
            # The freeze is the first step (D37): sequences or triggers can still be missing.
            return Assessment(Verdict.FROZEN, (Reason(Verdict.FROZEN, "cutback_unfinished",
                                                      "rollback --apply has not finished: sequences or triggers may "
                                                      "not be ready for the application's writes"), frozen))
        return Assessment(Verdict.FROZEN, (frozen,))

    # BROKEN
    # The target first: every other figure is about a cluster the replicator should not write to,
    # and run refuses to start on it (startup's target_changed).
    target_state = _get(doc, "target.state")
    if target_state == "other":
        add(broken, "target_changed", str(_get(doc, "target.text") or "not the cluster the first init recorded"))
    # The sentinel before process_down: starting the service, process_down's action, exits 3 at
    # once while the sentinel is there. process_down stays a reason (status --json lists both).
    if _get(doc, "sentinel", False):
        add(broken, "sentinel", _sentinel_message(doc))
    if not _get(doc, "process.alive", False):
        age = _get(doc, "process.heartbeat_age_seconds")
        when = f", last heartbeat {_ago(age)} ago" if age is not None else ""
        stopped = stopped_at(doc)
        add(broken, "process_down", (f"replication is stopped (since {_clock(stopped, now)})" if stopped is not None
                                     else "replication is not running") + when)
    stream_status = _get(doc, "stream.status")
    if stream_status in TERMINAL_STREAM_STATES:
        add(broken, "stream_failed",
            f"the CDC stream is {stream_status} ({_get(doc, 'stream.error') or 'no reason given'})")
    incomplete = int(_get(doc, "counts.incomplete_tx", 0) or 0)
    if incomplete > 0:
        add(broken, "incomplete_tx", f"{_count(incomplete, 'transaction')} {_are(incomplete)} missing records")
    dlq_pending = int(_get(doc, "counts.dlq_pending", 0) or 0)
    if dlq_pending >= thresholds.dlq_count:
        add(broken, "dlq_threshold", f"{_count(dlq_pending, 'dead-letter record')} {_are(dlq_pending)} pending")
    if canary_stalled(doc, thresholds):
        add(broken, "canary_stalled", "no canary has reached the target recently: changes are not flowing")
    if _get(doc, "invariants.record_balance_ok", True) is False:
        add(broken, "record_balance", f"record balance is off by {_get(doc, 'invariants.record_balance')}")
    infeasible = int(_get(doc, "tables.infeasible", 0) or 0)
    if infeasible > 0:
        add(broken, "infeasible", f"{_count(infeasible, 'table')} cannot be replicated")
    if headroom is not None and retention is not None:
        if headroom <= timedelta(0):
            add(broken, "headroom_expired", "unapplied changes may have expired from Kinesis")
        elif headroom < retention * 0.1:
            add(broken, "headroom_critical", f"{_hours(headroom)} left before unapplied changes expire")
    alive = bool(_get(doc, "process.alive", False))
    # Reloads (D44): a table left half-reloaded, a snapshot baseline not loaded yet, or a target
    # unfrozen after a rollback, are not copies of DSQL. A resync that runs is DEGRADED (below): it
    # is planned, and its end settles these.
    resync_running = bool(_get(doc, "resync.running", False))
    unfinished = [row for row in _get(doc, "resync.unfinished") or [] if isinstance(row, Mapping)]
    if unfinished and not resync_running:
        add(broken, "resync_unfinished", _unfinished_message(unfinished, now))
    tables_count = _get(doc, "verify.tables")
    not_loaded = _get(doc, "verify.not_loaded")
    if (_get(doc, "baseline.mode") == "snapshot" and not resync_running and isinstance(tables_count, int)
            and tables_count > 0 and not_loaded == tables_count):
        add(broken, "baseline_not_loaded", f"baseline.mode is snapshot and {not_loaded} of "
                                           f"{_count(tables_count, 'table')} {_are(not_loaded)} not loaded yet")
    unfrozen = _parse_time(_get(doc, "return_to_dsql.unfrozen_at"))
    if unfrozen is not None and alive and not resync_running:
        add(broken, "resync_required", f"the target was unfrozen after a rollback at {_clock(unfrozen, now)}: "
                                       "it is not a copy of DSQL until a full resync")

    # DEGRADED
    if target_state == "unknown":
        add(degraded, "target_unsure", str(_get(doc, "target.text")
                                           or "cannot tell whether this is the cluster the first init recorded"))
    if resync_running:
        add(degraded, "resync_running", _resync_message(doc, now))
    canary = _get(doc, "lag.canary_seconds")
    writer_ok = _get(doc, "lag.canary_writer_ok", True)
    behind = _get(doc, "lag.max_millis_behind")
    if canary is not None and canary > thresholds.lag_seconds:
        add(degraded, "canary_lag", f"replication lag is at least {_lag(canary)}, above {thresholds.lag_seconds:g}s")
    if writer_ok is False:
        add(degraded, "canary_writer", _canary_writer_message(_get(doc, "lag.canary_writer_error"), canary,
                                                              behind if alive else None, alive))
    elif alive and canary is None and _get(doc, "lag.canary_enabled", False):
        add(degraded, "canary_unmeasured", "no canary has reached the target yet: lag is not measured")
    if alive and behind is not None and behind > thresholds.lag_seconds * 1000:
        # The canary travels on one shard; this is the furthest behind of all of them.
        add(degraded, "shard_behind", f"a shard is {_lag(behind / 1000)} behind the stream tip")
    holds = int(_get(doc, "counts.hold", 0) or 0)
    oldest_hold = _get(doc, "counts.hold_oldest_seconds")
    # A hold younger than two minutes is a value on its way to being freed (D18): as a reason it
    # made the verdict flap, and run's notices with it. An age not known counts.
    if holds > 0 and (oldest_hold is None or oldest_hold >= thresholds.hold_seconds):
        add(degraded, "hold", f"{_count(holds, 'record')} {'waits' if holds == 1 else 'wait'} on a UNIQUE "
                              "conflict")
    if 0 < dlq_pending < thresholds.dlq_count:
        add(degraded, "dlq_pending", f"{_count(dlq_pending, 'dead-letter record')} {_are(dlq_pending)} pending")
    unmapped = int(_get(doc, "tables.unmapped_new", 0) or 0)
    if unmapped > 0:
        add(degraded, "unmapped_new",
            f"{_count(unmapped, 'table')} {'exists' if unmapped == 1 else 'exist'} in DSQL but {_are(unmapped)} not "
            f"replicated — rollback would lose {'it' if unmapped == 1 else 'them'}")
    dropped = _get(doc, "tables.columns_not_replicated") or {}
    if dropped:
        # No grace period, unlike table_warnings: the data is missing for as long as it lasts.
        columns = sum(len(v) for v in dropped.values())
        first = next(iter(dropped))
        add(degraded, "columns_not_replicated",
            f"{_count(columns, 'DSQL column')} in {_count(len(dropped), 'table')} {'has' if columns == 1 else 'have'} "
            f"no target column (e.g. {first}: {', '.join(dropped[first][:3])}) — rollback would lose "
            f"{'its' if columns == 1 else 'their'} values")
    if stream_status == "IMPAIRED":
        add(degraded, "stream_impaired", f"the CDC stream is IMPAIRED ({_get(doc, 'stream.error') or 'no reason'})")
    mismatching = int(_get(doc, "verify.mismatching", 0) or 0)
    if mismatching > 0:
        # Named, as rollback names them: the action is to verify these tables, and the names were
        # only in status --json (mismatching_tables), not on the screen, in the log or in SNS.
        names = list(_get(doc, "verify.mismatching_tables") or [])[:3]
        more = ", …" if mismatching > len(names) and names else ""
        add(degraded, "verify_mismatch", f"{_count(mismatching, 'table')} differed from DSQL at "
                                         f"{'its' if mismatching == 1 else 'their'} last verification"
            + (f": {', '.join(names)}{more}" if names else ""))
    failing = _get(doc, "verify.failing_tables") or {}
    if failing:
        first = sorted(failing)[0]
        add(degraded, "verify_failing", f"{_count(len(failing), 'table')} cannot be verified, e.g. {first}: "
                                        f"{str(failing[first])[:120]}")
    # Not a mismatch: verify cannot look for target rows DSQL lacks in such a table, so its passes
    # record no match (D91). Differences they find are recorded and show as verify_mismatch.
    unsearched = _get(doc, "verify.extra_rows_not_checked") or {}
    if unsearched:
        first = sorted(unsearched)[0]
        count = int(_get(doc, "verify.extra_rows_not_checked_count", 0) or 0) or len(unsearched)  # 20 are named
        add(degraded, "verify_incomplete", f"{_count(count, 'table')} cannot be searched for target rows DSQL "
                                           f"lacks, so verify records no match for them, e.g. {first}: "
                                           f"{str(unsearched[first])[:120]}")
    child = _get(doc, "verify.process")
    if alive and _get(doc, "verify.enabled") is not False and isinstance(child, Mapping) and child \
            and not child.get("alive"):
        down = _parse_time(child.get("down_since"))
        restarts = int(child.get("restarts") or 0)
        if restarts >= thresholds.verify_restarts or (
                down is not None and (now - down).total_seconds() >= thresholds.verify_down_seconds):
            add(degraded, "verify_down", f"continuous verification is not running ({_count(restarts, 'restart')}, "
                                         f"last exit {child.get('last_exit_code')}): "
                                         "tables are not verified again")
    oldest = _parse_time(_get(doc, "verify.oldest_last_match_at"))
    stale = timedelta(hours=thresholds.verify_stale_hours)
    unverified = int(_get(doc, "verify.unverified", 0) or 0)
    first_round = _parse_time(_get(doc, "verify.first_round_started_at"))
    # The grace for tables not verified yet counts from the first round's start, which run keeps
    # across its restarts and those of its verify process (the status document carries it over),
    # or, while no round has started (verification off, or held back by lag), from the first
    # init, which _dfr_meta keeps. Not from the init when a round is known: init can pass days
    # before the first run. Not verify_stale from the start either: a first round takes hours on a
    # large database (D39 for the dry run); until then the tables are not_verified (below), which is
    # DEGRADED too but sends no notice.
    since = first_round or first_run_at
    start = "verification started" if first_round is not None else "first init"
    # A reload or a checkpoint reset makes tables unverified again (D44): their grace counts from it.
    reload = _get(doc, "resync.finished_at") or _get(doc, "resync.started_at")
    for moment, what in ((_parse_time(reload), "last reload"),
                         (_parse_time(_get(doc, "verify.reset_at")), "checkpoint reset")):
        if moment is not None and (since is None or moment > since):
            since, start = moment, what
    off = "; continuous verification is off" if _get(doc, "verify.enabled") is False else ""
    waits = tables_waiting(_get(doc, "verify"))
    if oldest is not None and now - oldest > stale:
        # A moment a person reads (today's at the minute, another day's with its date), never
        # isoformat() (STYLE rule 4); the same words go to SNS and the log, without an age.
        add(degraded, "verify_stale", f"{_get(doc, 'verify.oldest_table')} was last verified {_clock(oldest, now)}"
                                      f"{off}")
    elif unverified and since is not None and now - since > stale:
        waits = 0                       # said here, with how long
        # The age of the anchor, not of the tables: one added last week waits for the round.
        add(degraded, "verify_stale",
            f"{_count(unverified, 'table')} not verified yet ({start} {_hours(now - since)} ago){off}")
    # Counted from the last dry run or, when there is none, from the first init (D39, S45).
    dry_run_days = _get(doc, "dry_run.days_ago")
    if dry_run_days is not None and dry_run_days > thresholds.dry_run_days:
        add(note, "dry_run_overdue", f"no rollback dry run for {_count(dry_run_days, 'day')}")
    warnings = int(_get(doc, "tables.warnings", 0) or 0)
    if (warnings > 0 and first_run_at is not None
            and now - first_run_at <= timedelta(days=thresholds.warnings_grace_days)):
        add(note, "table_warnings", f"{_count(warnings, 'table')} {'replicates' if warnings == 1 else 'replicate'} "
                                    "with warnings")
    if _get(doc, "invariants.lww_skip_ratio_anomaly", False):
        # What the ratio is, in words (the 2026-12-07 output review, finding S17).
        add(degraded, "lww_anomaly", "more records than usual were skipped as older than the target's row (LWW skip "
                                     "ratio)")
    slots = _get(doc, "aurora.inactive_slots") or []
    if slots:
        add(degraded, "inactive_slots", ("an inactive replication slot retains" if len(slots) == 1 else
                                         "inactive replication slots retain") + f" WAL: {', '.join(slots)}")
    if headroom is not None and retention is not None and retention * 0.1 <= headroom < retention * 0.5:
        add(degraded, "headroom_low", f"{_hours(headroom)} left before unapplied changes expire")
    cache_age = _get(doc, "cache.age_seconds")
    held = _get(doc, "process.lease_held_seconds")
    if alive and cache_age is not None and cache_age > STALE_CACHE_SECONDS:
        add(degraded, "status_stale", f"the replicator has not refreshed its status for {_ago(cache_age)}")
    elif (alive and _get(doc, "cache.present") is False and held is not None and held > STALE_CACHE_SECONDS):
        add(degraded, "status_stale", f"the replicator started {_ago(held)} ago and has not written its status yet")
    elif alive and _get(doc, "cache.present") is False:
        # Right after the start nothing is judged yet: never READY then (H20). Only status sees
        # it: the replicator's own document has no cache block.
        add(degraded, "starting", f"the replicator started {_ago(held)} ago and has not judged replication yet"
            if held is not None else "the replicator started and has not judged replication yet")
    changed = [str(s) for s in _get(doc, "config.changed") or []]
    if alive and changed:
        add(note, "config_not_applied", f"the configuration changed since the replicator started "
                                        f"({', '.join(changed)}); it still uses the old one")

    # What the rollback refuses as "not verified yet". Not while something is broken or a resync runs:
    # clearing that comes first, and it says so; nor in the first minute (``starting``).
    unknown = _get(doc, "cache.present") is True and not isinstance(tables_count, int)     # no figures at all (H20)
    if ((waits or unknown) and alive and _get(doc, "cache.present") is not False
            and not any(r.verdict is broken or r.code == "resync_running" for r in reasons)):
        add(degraded, "not_verified", "no table verified yet" if unknown else
            f"{waits} of {_count(int(tables_count), 'table')} not verified yet")

    order = {Verdict.FROZEN: 0, Verdict.BROKEN: 1, Verdict.DEGRADED: 2, Verdict.READY: 3}
    first = {code: rank for rank, code in enumerate(DEGRADED_FIRST)}
    first["not_verified"] = len(first) + 1      # last: a wait, after what needs a look
    # Stable: rule order otherwise, within a verdict.
    reasons.sort(key=lambda r: (order[r.verdict], first.get(r.code, len(DEGRADED_FIRST)) if r.verdict is degraded
                                else len(DEGRADED_FIRST)))
    verdict = reasons[0].verdict if reasons else Verdict.READY
    return Assessment(verdict, tuple(reasons))


# The DEGRADED reasons listed first, most severe first: a target the server cannot name (the
# rollback may freeze another database), a resync reloading tables (a rollback now freezes a
# half-reloaded table), rows that differ from DSQL, tables verify cannot check, DSQL columns and
# tables a rollback would lose. The others clear by themselves (lag, holds) or can wait (a dry
# run); these change what a rollback brings back.
DEGRADED_FIRST = ("target_unsure", "resync_running", "verify_mismatch", "verify_failing", "columns_not_replicated",
                  "unmapped_new")


def tables_left(verify: Any) -> int:
    """The tables still to compare: the unverified ones less those that differ (they have their
    result) and those no pass can record a match for (``failing_tables``, ``extra_rows_not_checked``:
    a wait would never end on them). ``verify``: the document's block."""
    if not isinstance(verify, Mapping):
        return 0
    unverified = _number(verify.get("unverified"))
    if not unverified:
        return 0
    by_state = verify.get("by_state") if isinstance(verify.get("by_state"), Mapping) else None
    differ = _number(by_state.get("differs")) if by_state else min(_number(verify.get("mismatching")), unverified)
    mismatching = {str(t) for t in verify.get("mismatching_tables") or []}
    failing = verify.get("failing_tables") if isinstance(verify.get("failing_tables"), Mapping) else {}
    unsearched = verify.get("extra_rows_not_checked")
    unsearched = unsearched if isinstance(unsearched, Mapping) else {}
    stuck = {str(t) for t in (*failing, *unsearched)} - mismatching      # type: ignore[misc]
    names = {str(t) for t in verify.get("unverified_tables") or []}
    if len(names) >= unverified:
        stuck_count = len(stuck & names)
    else:           # the list is cut: the tables named, and those it counts without a name
        stuck_count = len(stuck) + max(0, _number(verify.get("extra_rows_not_checked_count")) - len(unsearched))
    return max(0, unverified - differ - stuck_count)


def tables_waiting(verify: Any) -> int:
    """The tables ``rollback`` refuses as ``not verified yet`` (``cutback_cmd._check_verified``):
    ``tables_left`` without those a resync holds or left half-reloaded, which are the resync's.
    0 without the number of tables (a document that does not say)."""
    if not isinstance(verify, Mapping) or not _number(verify.get("tables")):
        return 0
    by_state = verify.get("by_state") if isinstance(verify.get("by_state"), Mapping) else {}
    held = _number(by_state.get("reloading")) + _number(by_state.get("reload_unfinished"))  # type: ignore[union-attr]
    return max(0, tables_left(verify) - held)


def _number(value: Any) -> int:
    return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else 0


def _are(n: int) -> str:
    """The verb after ``output.count``: ``1 transaction is``, ``2 transactions are`` (X15)."""
    return "is" if n == 1 else "are"


def _resync_message(doc: Mapping[str, Any], now: datetime) -> str:
    """``3 of 19 tables done · app.orders 1,204,331 of about 4,000,000 rows · about 1h 5m left ·
    started 05:12 UTC by ssm-user``: where the running resync is (H21), and its time left once run
    has one (``eta``)."""
    tables = list(_get(doc, "resync.tables") or [])
    done = list(_get(doc, "resync.done") or [])
    parts = [f"{len(done)} of {_count(len(tables), 'table')} done" if tables else "a resync runs"]
    current = _get(doc, "resync.current")
    if isinstance(current, Mapping) and current.get("table"):
        rows, estimate = int(current.get("rows") or 0), current.get("estimate")
        parts.append(f"{current['table']} {rows:,} of about {_count(int(estimate), 'row')}" if estimate
                     else f"{current['table']} {_count(rows, 'row')}")
    left = _get(doc, "resync.eta_seconds")
    if isinstance(left, (int, float)) and not isinstance(left, bool) and left > 0:
        parts.append(f"about {format_duration(eta.rounded(left))} left")      # other6, batch D's D22
    started = _clock(_parse_time(_get(doc, "resync.started_at")), now)
    by = _get(doc, "resync.by")
    if started:
        parts.append(f"started {started}" + (f" by {by}" if by else ""))
    return " · ".join(parts)


def _unfinished_message(rows: list[Mapping[str, Any]], now: datetime) -> str:
    """``app.orders: upsert phase since 2026-12-01 05:40 UTC, 1,204,331 rows copied``, and how many
    more tables an interrupted resync left."""
    first = rows[0]
    since = _clock(_parse_time(first.get("since")), now)
    text = (f"{first.get('table')}: {first.get('phase')} phase" + (f" since {since}" if since else "")
            + f", {_count(int(first.get('rows') or 0), 'row')} copied")
    if len(rows) > 1:
        text += f"; {_count(len(rows) - 1, 'more table')}"
    return text


def _sentinel_message(doc: Mapping[str, Any]) -> str:
    """With the sentinel's line when status could read it (``sentinel_detail``): how many fatal
    exits, the time of the last one, from which the journal has the error, and that error. A
    word longer than half a line (a path, a quoted value) is cut: status keeps to 76 columns. The
    reason's code, ``[sentinel]``, names the runbook's section; the message does not say the
    internal word again (the 2026-12-07 output review, STYLE: "sentinel" is jargon)."""
    detail = " ".join(word if len(word) <= 40 else word[:39] + "…"
                      for word in str(_get(doc, "sentinel_detail") or "").split())
    if not detail:
        # Another user's file (the service user owns it): the action's time is in it.
        return ("the replicator refuses to start after repeated fatal errors; dfr status, as the service user, "
                "shows when and why")
    if len(detail) > 200:
        detail = detail[:199] + "…"
    return f"the replicator refuses to start: {detail}"


def _canary_writer_message(error: Any, canary: Optional[float], behind: Optional[float], alive: bool) -> str:
    """During a DSQL outage the rollback is decided here. The lag figure is the last one measured
    before the writes failed, so it is said as such, and the shards' own lag, which still moves,
    is given next to it while run is running: the document's figure is run's last otherwise."""
    error = str(error or "").strip()
    text = "the canary cannot be written to DSQL" + (f" ({error[:59]}…)" if len(error) > 60 else
                                                     f" ({error})" if error else "")
    text += ": lag not measured" + (f" (last {_lag(canary)})" if canary is not None else "")
    if not alive:
        return text + "; replication is not running, so no shard lag is current"
    return text + (f"; the furthest shard is {_lag(behind / 1000)} behind" if behind is not None
                   else "; no shard lag is known")


def _frozen_message(doc: Mapping[str, Any]) -> str:
    """Who froze the target and why, and what replication left unapplied at the freeze. Those
    counts no longer change. They are not reasons of their own: the hold, dead-letter and
    transaction actions (wait, replay) do not apply any more; the records can only be reviewed."""
    # The owner id has colons of its own (user@instance:pid:start): "by" and "reason" keep it
    # apart from the reason.
    by, why = _get(doc, "frozen_by"), _get(doc, "frozen_reason")
    who = "; ".join(part for part in (f"frozen by {readable_owner(by)}" if by else "", f"reason: {why}" if why else "")
                    if part)
    text = "the target belongs to the application; do not start replication" + (f" ({who})" if who else "")
    left = [_count(number, noun) for number, noun in (
        (int(_get(doc, "counts.hold", 0) or 0), "hold"),
        (int(_get(doc, "counts.dlq_pending", 0) or 0), "dead letter"),
        (int(_get(doc, "counts.incomplete_tx", 0) or 0), "incomplete transaction")) if number]
    if left:
        text += f"; left at the freeze: {', '.join(left)}, listed with --verbose"
    return text


def _lag(seconds: float) -> str:
    return f"{seconds:.1f}s" if seconds < 60 else _ago(seconds)


STALE_CACHE_SECONDS = 180      # run writes the status document every 60 seconds
TERMINAL_STREAM_STATES = ("FAILED", "DELETING", "DELETED")   # the CDC stream delivers nothing more (8-8)


def _ago(seconds: float) -> str:
    """A duration as every screen spells it (``format_duration``: ``1h``, ``1m 5s``; STYLE rule 4,
    the 2026-12-07 output review, findings S16 and S24): ``1h 0m`` before."""
    return format_duration(int(seconds))


def _hours(delta: timedelta) -> str:
    """``3d 2h``, ``2h 15m``, ``30m``: ``format_duration``'s two units (``0h 30m`` and ``2d 0h``
    before, STYLE rule 4)."""
    return format_duration(max(0, int(delta.total_seconds())))


@dataclass
class StreamHealth:
    """What the stream health job last saw (8-8, §3.12). Written by the supervisor thread only."""

    cdc_status: Optional[str] = None
    cdc_error: Optional[str] = None
    cdc_checked_at: Optional[datetime] = None
    cdc_check_error: Optional[str] = None
    retention_hours: Optional[int] = None
    retention_checked_at: Optional[datetime] = None
    retention_increases: list[dict[str, Any]] = field(default_factory=list)   # retention.Retention.as_cache
    failed_at: Optional[datetime] = None      # first seen FAILED: drain everything delivered before this

    def as_cache(self) -> dict[str, Any]:
        return {
            "stream": {"status": self.cdc_status, "error": self.cdc_error,
                       "checked_at": _iso(self.cdc_checked_at), "check_error": self.cdc_check_error,
                       "failed_at": _iso(self.failed_at)},
            "retention": {"hours": self.retention_hours, "checked_at": _iso(self.retention_checked_at),
                          "increases": self.retention_increases},
        }


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None
