# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin state unfreeze | reset | drop`` (requirements 7-2-3, 17-11-3, 18-13).

All three change data and are used rarely (D14, D35): without ``--yes`` they preview what they
would do. In a terminal they then ask for ``yes`` (unfreeze also for its reason); without one
they say ``dry run: nothing changed``, name the command with ``--yes`` (confirmed, S4) and exit
2 (the benchmark review of 2026-12-09, rank 10: it was 0, S5). Every other command they print is a
person's, without ``--yes``: it shows and asks. ``reset``
and ``drop`` refuse while replication is on (a live replicator holds the lease), before any preview.

- ``unfreeze``: lift the rollback freeze, and record who did it and why. On a frozen target it
  prints why that is dangerous first, and after it the one recipe back to DSQL with the
  unfreeze's time filled in.
- ``reset``: empty the replication state (positions, watermarks, catalogs, evidence) so the next
  ``init`` starts over. Keeps the saved trigger definitions, the rollback log, the freeze and the
  schema version.
- ``drop``: remove ``_dfr_meta`` and the DSQL canary init made (its table, and its schema when
  nothing else is in it). With ``source.database_role`` admin it drops the canary over its own
  connection; with a dedicated role it prints the statements the DSQL admin role runs. Without
  ``--yes`` it shows what would go and the one command with every flag needed (in a terminal,
  ``yes`` confirms all of it); run again, it drops only what is left. With ``--yes`` it refuses
  while saved triggers have not been restored unless ``--force``: the drop loses their saved
  definitions (re-test P-27: no word says they exist nowhere else, which no one can check). On
  a frozen target (D95) it prints what goes with the freeze record and needs ``--drop-freeze`` as
  well. It does not send the operator through ``unfreeze`` first: an unfrozen target that still
  has its checkpoints and a passed init is one ``systemctl start`` away from replaying DSQL over
  the application's writes, while a target without ``_dfr_meta`` cannot replicate until a new
  first init. Every replicator on a DSQL cluster with the same ``source.canary_schema`` writes
  the same canary row, so a row that changes while this replicator is stopped is kept: another
  replicator still writes it (``--drop-shared-canary`` drops it anyway). After a drop of
  ``_dfr_meta`` it writes the drop marker, ``<state_dir>/state-dropped.json`` (S12,
  ``host_state``): ``dfr``, ``dfr start`` and ``startup_plan`` read it, since the freeze record
  and the watermarks went with ``_dfr_meta``.

  What a confirmed drop did with the canary is a ``Dropped`` (``CANARY_STATES``): dropped,
  none left, gone with a deleted DSQL cluster (DSQL does not answer and AWS says the cluster
  does not exist), left to the DSQL admin role, kept for another replicator, not checked (DSQL
  did not answer) or failed. Its screen says it one line each, then ``_dfr_meta``, then the one
  command left to run; ``dfr teardown``'s drop child reports the same ``Dropped`` as JSON, and
  the teardown says it in its own steps (the 2026-12-07 output review, findings F1, F2, F9 and
  X13). A deleted DSQL cluster stopped every drop at "DSQL did not answer", so the teardown
  never finished and the AWS part never ran (F2).
"""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, TextIO

from .. import activity, host_state
from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..host import parse_owner_id, readable_owner
from ..meta import checkpoint, cutback_log, dlq, hold, init_record, lease, ledger, markers, operation, schema
from ..runnable import Command, dfr, return_to_dsql_steps
from ..sentinel import state_dir as default_state_dir
from ..services import Services
from ..source.dsql_catalog import CANARY_TABLE
from ..target import triggers
from ..target.db import TargetDb
from ..target.dialect import META_SCHEMA
from . import surface
from .output import (
    SGR,
    blocker_row,
    cells,
    command_lines,
    count,
    format_duration,
    listed,
    look_row,
    next_block,
    paint,
    prose_lines,
    say_details,
    state_line,
    stop_rows,
    when,
    wrap,
)
from .prompt import Answer, Ask, ask_line, confirm_question, preview_then_ask, say_cancelled
from .report import Report, print_report

# Replication state that `reset` empties. saved_objects, cutback_log, lease and meta_version stay.
RESET_TABLES = ("checkpoint", "watermark", "stream_identity", "fragment_buffer", "dlq", "hold", "catalog_cache",
                "tx_ledger", "canary", "verify_log", "status_cache", "snapshot_progress")

# Every line at most 76 columns (S27).
UNFREEZE_WARNING = """\
WARNING: the freeze protects the application's writes.
  rollback --apply froze replication because the target became the
  application's database. If the application has written to the target
  since then, do not resume replication: the DSQL changes still in Kinesis
  (up to the retention period) would be applied over those writes, and
  last-writer-wins cannot tell, because the application's writes leave no
  watermark.
  To replicate from DSQL again, load every table from DSQL again after
  unfreezing, before the application uses the target again: the unfreeze
  and then dfr give each step, in order."""


# Printed by `drop` on a frozen target before anything else is decided, as unfreeze prints its own.
DROP_FROZEN_WARNING = """\
WARNING: replication is frozen by rollback, and
  the freeze record is part of _dfr_meta. Dropping _dfr_meta removes it:
  nothing then marks this target as the application's. Replication cannot
  start without _dfr_meta, but a new init creates it again, drops the MySQL
  triggers of replicated tables and lets the replicator apply DSQL changes
  over the application's writes. Drop only if replication is never to run
  on this target again."""


RETURN_SECTION = "(runbook, Returning to DSQL after a rollback)"


def _lines(text: str, *, width: int = 76) -> list[str]:
    """A preview's line wrapped at ``width`` cells (``output.wrap``, V2-16), its continuation 2
    deeper than its indent. A painted line (a bold command) that fits, measured plain, stays whole:
    its color counts toward no width."""
    if SGR.search(text) and cells(text) <= width:
        return [text]
    indent = len(text) - len(text.lstrip(" "))
    return wrap(text, width, subsequent_indent=" " * (indent + 2), orphans=False) or [text]


def _said(text: str) -> str:
    """A line of the screen wrapped at 76 (S27), its continuation 2 deeper, with its newline."""
    return "\n".join(_lines(text)) + "\n"


def _preview(command: str, verdict: str, impact: Sequence[str]) -> Report:
    """A preview of ``admin state <command>``: the verdict, then what it would do (D34's would-do
    list, shown by default). These commands have neither --verbose nor --json."""
    return Report(command=f"admin state {command}", config="", checks=[], verdict=verdict,
                  sections=[("", [line for text in impact for line in _lines(text)])], verbose_option=False,
                  json_option=False)


def _asked(report: Report, ask: Ask, *, yes: bool, out: TextIO, stdin: TextIO, color: bool = False) -> Optional[int]:
    """The preview and the question of ``admin state <command>``: None to go on, else the exit
    code, 0 declined at the question, 2 previewed without a terminal (the leaf's)."""
    outcome = preview_then_ask(report, ask, yes=yes, out=out, stdin=stdin, color=color)
    if outcome == "go":
        return None
    if outcome == "declined":
        activity.note("declined at the prompt")
        return ExitCode.OK
    return surface.find(("admin", "state", report.command.rsplit(" ", 1)[-1])).previewed_exit


# What a command in progress refuses here (batch B's review, B-C8; a row of the lock matrix, not
# a lock of their own): a reset empties status_cache, where a rollback and a teardown keep their
# rows, and the state a rollback checks; a drop removes _dfr_meta, where a rollback records its
# freeze. A teardown's own drop runs under the teardown's lock, so a drop is not refused for one.
IN_PROGRESS_REFUSES: Mapping[str, tuple[str, ...]] = {"reset": ("rollback", "teardown"), "drop": ("rollback",)}
IN_PROGRESS_WHY: Mapping[tuple[str, str], str] = {
    ("reset", "rollback"): "a reset now would empty the replication state the rollback checks and records in",
    ("reset", "teardown"): "a reset now would empty the replication state the teardown reports and drops",
    ("drop", "rollback"): f"a drop now would remove {META_SCHEMA}, where the rollback records its freeze",
}


def _refuse_in_progress(db: TargetDb, command: str) -> None:
    """``admin state reset`` and ``drop`` while a rollback (or, for a reset, a teardown) holds its
    lock: refused, exit 1, nothing changed, with the refusal's way out (``operation.refusal``).
    Reads only (``operation.read`` ends with a rollback); a store without ``status_cache`` reads
    as nothing in progress."""
    found = operation.read(db)
    for kind in IN_PROGRESS_REFUSES[command]:
        entry = operation.held_by(db, kind, found=found)
        if entry is not None:
            raise operation.refusal(f"`admin state {command}`", entry, why=IN_PROGRESS_WHY[(command, kind)])


def _still_stopped(db: TargetDb, command: str, *, frozen: bool) -> None:
    """After the question: replication may have started, a rollback frozen the target, or one
    started, while the operator read the preview. Each refuses what was confirmed."""
    state = lease.read_state(db)
    db.rollback()
    _refuse_while_running(state, command)
    _refuse_in_progress(db, command)
    if (state.frozen_at is not None) != frozen:
        raise ReplicatorError(f"`admin state {command}` refused: the freeze changed while you were asked",
                              why="the preview was of a target " + ("frozen" if frozen else "not frozen"),
                              action="nothing was changed: run the same command again to see what it would do now")


def _reset_impact(db: TargetDb, frozen: bool) -> list[str]:
    """What `reset` deletes that exists nowhere else, counted before anything changes."""
    letters = dlq.pending_count(db)
    held, _ = hold.count(db)
    incomplete = ledger.counts(db).get("incomplete", 0)
    shards = len(checkpoint.load_progress(db))
    db.rollback()
    lines = []
    if letters or held or incomplete:
        lines.append(f"  deleted for good: {_lost(letters, held, incomplete)}: changes the target never got, kept "
                     "nowhere else")
    else:
        lines.append("  no pending dead letters, held records or incomplete transactions to lose")
    lines.append(f"  forgotten: the position of {count(shards, 'shard')}, every row's last-writer-wins watermark, the "
                 "cached "
                 "catalogs and the verification record; the next init is a first init "
                 "(--confirm-migration-complete and the baseline check)")
    lines.append("  kept: saved trigger definitions, the rollback log" + (" and the freeze" if frozen else ""))
    return lines


def _lost(letters: int, held: int, incomplete: int) -> str:
    """``2 pending dead letters, 0 held records, 1 incomplete transaction``: no ``(s)`` (STYLE
    rule 3; the 2026-12-07 output review, finding X15)."""
    return (f"{count(letters, 'pending dead letter')}, {count(held, 'held record')}, "
            f"{count(incomplete, 'incomplete transaction')}")


def _refuse_while_running(state: lease.LeaseState, command: str) -> None:
    if state.held and state.frozen_at is None:
        # Who runs it and when it last said so, not the lease's words (the run words of 2026-12-24
        # reverse the "Rules that stay" of the 2026-12-07 output review, which kept run: the state
        # is replication and the process the replicator; "holds the lease" and "heartbeat" go).
        raise ReplicatorError(f"`admin state {command}` refused: replication is on",
                              why=f"the replicator runs as {readable_owner(state.owner_id)}, last heard from "
                                  f"{format_duration(state.seconds_since_heartbeat or 0)} ago",
                              action="stop replication first", commands=(dfr("stop"),))


def _open(cfg: ReplicatorConfig, services: Services) -> TargetDb:
    db = services.open_target(cfg, admin=True)
    try:
        schema.require_current(db)
    except BaseException:
        db.close()
        raise
    return db


def freeze_owner(frozen_by: Optional[str]) -> str:
    """Who froze the target, as a person reads it: ``dba on i-0abc`` for ``dba@i-0abc:4123:17``.
    The freeze was made by a rollback that has ended, so its pid is noise (the 2026-12-07 output
    review, finding F24); the replicator's lease owner keeps its pid (``host.readable_owner``): it
    tells a process that still runs."""
    if not frozen_by:
        return "unknown"
    instance, _ = parse_owner_id(frozen_by)
    user, at, where = instance.partition("@")
    return f"{user} on {where}" if at else instance


def _frozen_text(state: lease.LeaseState) -> str:
    """``frozen at 2026-12-03 10:00 UTC by dba on i-0abc; reason: DSQL incident INC-1``: the
    moment as every screen writes one (STYLE rule 4), who as the rollback's screen names them
    (F24)."""
    moment = when(state.frozen_at, datetime.now(timezone.utc), ago=False) if state.frozen_at else "an unknown time"
    by = f" by {freeze_owner(state.frozen_by)}" if state.frozen_by else ""
    why = f"; reason: {state.frozen_reason}" if state.frozen_reason else ""
    return f"frozen at {moment}{by}{why}"


def aws_place(region: str, account: str) -> str:
    """``ap-northeast-2, account 111122223333``: where in AWS, one wording on every screen."""
    return f"{region}, account {account}"


def named_target(cfg: ReplicatorConfig) -> str:
    """The target as a question about it names it (qw11 of the 2026-12-09 CLI benchmark): its
    cluster or instance id, its Region and its account, ``app-fallback (ap-northeast-2, account
    111122223333)``. From the configuration, without a call: the id and Region of target.host's
    RDS name, the account of the Kinesis stream, the deployment's own (dfr setup clone makes the
    clone in the stream's account and Region). Another name (an address, a DNS alias) is named
    whole and alone: nothing says where it is, and the stream's place would read as the host's
    (UX-12 of batch A's review)."""
    region = cfg.target.rds_region
    if region is None:
        return cfg.target.host
    return f"{cfg.target.host_label} ({aws_place(region, cfg.source.account_id)})"


REASON_QUESTION = "Why do you unfreeze? (recorded with the unfreeze)"
# The --reason a printed command carries until the operator says why: refused when given as is.
UNFREEZE_PLACEHOLDER = "<why you unfreeze>"


def refuse_placeholder(reason: Optional[str], placeholder: str, command: str) -> None:
    """A ``--reason`` pasted with the placeholder of a printed command still in it would be
    recorded as the reason (the 2026-12-07 output review, finding F3): refused before anything
    is read."""
    if (reason or "").strip() == placeholder:
        raise ConfigError(f"{command} --reason still holds the placeholder {placeholder}",
                          action="say why in its place, for the record kept with it")


def run_unfreeze(cfg: ReplicatorConfig, services: Services, *, yes: bool, out: TextIO,
                 reason: Optional[str] = None, stdin: TextIO = sys.stdin, color: bool = False) -> int:
    """Lift the freeze. Without --yes: the warning and a preview; in a terminal it asks for
    ``yes`` and then the reason (unless --reason gave it), without one the command with --yes and
    --reason (exit 2, the leaf's ``previewed_exit``). A --reason that is still the placeholder is
    refused (F3)."""
    refuse_placeholder(reason, UNFREEZE_PLACEHOLDER, "admin state unfreeze")
    db = _open(cfg, services)
    try:
        state = lease.read_state(db)
        db.rollback()
        if state.frozen_at is None:
            out.write(state_line("nothing to do", "replication is not frozen", color=color) + "\n")
            return ExitCode.OK
        out.write(UNFREEZE_WARNING + "\n")
        if not yes:
            given = (reason or "").strip()
            target = named_target(cfg)
            report = _preview("unfreeze", f"admin state unfreeze would lift the freeze on {target}: replication "
                                          "could start again", [f"  {_frozen_text(state)}"])
            # One line of at most 70 cells (conventions §4): the preview above names the target.
            again = dfr("admin", "state", "unfreeze", *(["--reason", given] if given else []))
            ask = Ask("yes", confirm_question("yes", "lift the freeze"),
                      (dfr("admin", "state", "unfreeze", "--yes", "--reason", given or UNFREEZE_PLACEHOLDER),),
                      again=(again,))
            stopped = _asked(report, ask, yes=False, out=out, stdin=stdin, color=color)
            if stopped is not None:
                return stopped
            # Only a terminal goes on without --yes: ask it there, as rollback asks its own.
            reason = given or ask_line(REASON_QUESTION, stdin=stdin, out=out)
            if not reason:
                # A cancel as the rollback's empty reason says it (canonical 5): run it again.
                say_cancelled(out, "a reason", Answer(""), again=(again,), color=color)
                activity.note("declined at the prompt")
                return ExitCode.OK
        # Who and why, for the record (F81); the marker of a return to DSQL is this row (D6).
        lease.unfreeze(db, lambda before: cutback_log.record(db, cutback_log.UNFREEZE, {
            "frozen_at": before.frozen_at.isoformat() if before.frozen_at else None,
            "frozen_by": before.frozen_by, "frozen_reason": before.frozen_reason,
            "unfrozen_by": activity.who(), "reason": reason, "process": services.identity.owner_id}, commit=False))
        marker = markers.return_to_dsql(db)
        db.rollback()
        unfrozen_at = marker.unfrozen_at if marker is not None else datetime.now(timezone.utc)
        print_report(unfreeze_report(unfrozen_at, config_label=""), out, color=color, title=False)
        return ExitCode.OK
    finally:
        db.close()


def unfreeze_report(unfrozen_at: datetime, *, config_label: str) -> Report:
    """The unfreeze's result: the one recipe back to DSQL, its time the unfreeze's (OP16). Nothing
    was paused at the rollback, so there is nothing to turn on again (D48). The screen's next: is
    its first step, on one line without the guide's citation (2026-12-18 defaults); the full
    rendering (the log, --verbose) has every step under then:, --json the note with the citation.
    Line 1 is the state, with a lead (conventions §1); the verdict stays for --json. print_report
    records line 1, so the state is built without recording it here."""
    at = unfrozen_at.astimezone(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    return Report(command="admin state unfreeze", config=config_label, checks=[],
                  verdict="unfrozen: replication may resume only after a resync from DSQL",
                  state=state_line("done", "unfrozen; replication may resume only after a resync from DSQL",
                                   record=False),
                  next_note=f"rebuild the target from DSQL, in this order {RETURN_SECTION}",
                  next_label=UNFROZEN_LABEL,
                  next=return_to_dsql_steps(unfrozen_at=at), verbose_option=False, json_option=False)


UNFROZEN_LABEL = "rebuild the target from DSQL, starting with its baseline"


def run_reset(cfg: ReplicatorConfig, services: Services, *, yes: bool, out: TextIO,
              stdin: TextIO = sys.stdin, color: bool = False) -> int:
    db = _open(cfg, services)
    try:
        state = lease.read_state(db)
        db.rollback()
        _refuse_while_running(state, "reset")
        _refuse_in_progress(db, "reset")
        # One deployment per database (Q9, NC-61, F-10): on a database dfr did not make, another
        # setup's state is that setup's; its own teardown drops it, this one empties none of it.
        if init_record.effective_existing(cfg, db) is not None:
            other = other_setup(cfg, db)
            if other is not None:
                raise other_setup_error(other, by="admin state reset")
        if not yes:
            report = _preview("reset", "admin state reset would empty the replication state",
                              _reset_impact(db, state.frozen_at is not None))
            ask = Ask("yes", confirm_question("yes", "empty it"), (dfr("admin", "state", "reset", "--yes"),),
                      again=(dfr("admin", "state", "reset"),))
            stopped = _asked(report, ask, yes=False, out=out, stdin=stdin, color=color)
            if stopped is not None:
                return stopped
            _still_stopped(db, "reset", frozen=state.frozen_at is not None)
        d = db.dialect
        if d.is_mysql:
            for table in RESET_TABLES:          # TRUNCATE commits on its own in MySQL
                db.execute(f"TRUNCATE TABLE {d.meta(table)}")
        else:
            db.execute("TRUNCATE " + ", ".join(d.meta(t) for t in RESET_TABLES))
        lease.queue_ahead_of_batches(db)
        db.execute(f"UPDATE {d.meta('lease')} SET owner_id = NULL, instance_id = NULL, acquired_at = NULL, "
                   "heartbeat_at = NULL, heartbeat_seq = heartbeat_seq + 1 WHERE id = 1")
        db.commit()
        kept = "saved trigger definitions, the rollback log" + (" and the freeze" if state.frozen_at else "")
        # Line 1 the state (a lead, no command name), what is kept its one row; what was emptied
        # goes to the record (the 2026-12-18 redesign).
        out.write(state_line("done", "the replication state is empty", color=color) + "\n")
        activity.keep("  emptied  shard positions, watermarks, dead letters, holds, transactions, catalogs, "
                      "verification")
        out.write("\n".join(prose_lines(kept, indent=0, hang=8, width=76, lead="  kept  ")) + "\n")
        if state.frozen_at is not None:
            # The frozen half of the one recipe back to DSQL: the reset is done, the unfreeze is next
            # (it prints the rest of the recipe); one line, no citation (2026-12-18 defaults).
            note, commands = "lift the freeze, which prints the way back to DSQL", \
                return_to_dsql_steps(unfrozen_at=None)[1:]
        else:
            note = "a first init again, with the baseline check"
            commands = (dfr("init", "--confirm-migration-complete"),)
        # One blank line before next: (R-D), its commands a block to copy (R-A).
        out.write("\n" + "\n".join(command_lines(note, commands, here="host", label="next:", label_indent=0,
                                                 color=color)) + "\n")
        return ExitCode.OK
    finally:
        db.close()


# --------------------------------------------------------------------------- drop


WATCH_MARGIN_SECONDS = 5
_sleep = time.sleep
_clock = time.monotonic
# What became of the DSQL canary in a drop (``Dropped.canary``): dropped over the replicator's own
# connection; none left to drop; gone with its deleted DSQL cluster (F2); left to the DSQL admin
# role, which runs the statements printed; kept, another replicator writes it; unchecked, DSQL did
# not answer; failed, a statement failed. The teardown's record keeps it (finding F1).
CANARY_STATES = ("dropped", "none", "gone", "left", "kept", "unchecked", "failed")


@dataclass(frozen=True)
class CanaryFound:
    """What is left of the DSQL canary init made: its table, and its schema when that can go too
    (nothing else in it, not public)."""

    schema: str
    table: bool = False
    schema_left: bool = False
    error: Optional[str] = None        # DSQL did not answer
    shared_age: Optional[float] = None  # another replicator wrote the row this many seconds ago: kept
    gone: bool = False                 # DSQL says the cluster does not exist: the canary went with it

    @property
    def statements(self) -> list[str]:
        """One DDL statement each: DSQL allows one per transaction. None for a shared canary."""
        if self.shared_age is not None:
            return []
        return ([f"DROP TABLE {self.schema}.{CANARY_TABLE}"] if self.table else []) + \
            ([f"DROP SCHEMA {self.schema}"] if self.schema_left else [])

    @property
    def names(self) -> str:
        return " and ".join(([f"table {self.schema}.{CANARY_TABLE}"] if self.table else [])
                            + ([f"schema {self.schema}"] if self.schema_left else []))


@dataclass(frozen=True)
class Dropped:
    """What a confirmed drop did: its own screen says it (``drop_lines``), and the teardown's drop
    child reports it as JSON (``dropped_json``), so that the teardown's verdict follows what the
    drop did rather than saying the canary is dropped when it was kept, left to the DSQL admin
    role or not checked (the 2026-12-07 output review, findings F1, F2 and X13)."""

    meta: bool                                   # _dfr_meta was there and is dropped now
    canary: str                                  # one of CANARY_STATES
    frozen: bool = False                         # the freeze record went with _dfr_meta
    pending: int = 0                             # unrestored trigger definitions that went with it
    names: str = ""                              # dropped, left: "table dfr._dfr_canary and schema dfr"
    statements: tuple[str, ...] = ()             # left: for the DSQL admin role, one at a time
    role: str = "admin"                          # source.database_role
    error: Optional[str] = None                  # unchecked, failed: what DSQL said
    shared_age: Optional[float] = None           # kept: seconds since the other replicator wrote it
    schema: str = ""                             # source.canary_schema
    cluster: str = ""                            # source.cluster_id
    # A database dfr did not make (target.existing, batch F): its identifier, the saved triggers the
    # teardown created again as their definers, and those on the table already, taken as the
    # owner's (trigger, table).
    existing: Optional[str] = None
    restored: tuple[str, ...] = ()
    taken: tuple[tuple[str, str], ...] = ()

    @property
    def canary_done(self) -> bool:
        """False when the canary may still be there and nothing here dropped it or says who does
        (DSQL did not answer, or a statement failed): run again, the drop takes what is left."""
        return self.canary not in ("unchecked", "failed")


def dropped_json(done: Dropped) -> dict[str, Any]:
    document = {"meta": done.meta, "canary": done.canary, "frozen": done.frozen, "pending": done.pending,
                "names": done.names, "statements": list(done.statements), "role": done.role, "error": done.error,
                "shared_age": done.shared_age, "schema": done.schema, "cluster": done.cluster}
    # A database dfr did not make: only then (a clone's drop says what it always said).
    if done.existing is not None:
        document.update(existing=done.existing, restored=list(done.restored),
                        taken=[list(pair) for pair in done.taken])
    return document


def dropped_from_json(document: Mapping[str, Any]) -> Dropped:
    """``dropped_json``'s inverse; ValueError for another shape."""
    canary = document.get("canary")
    if canary not in CANARY_STATES or not isinstance(document.get("meta"), bool):
        raise ValueError("not a drop's outcome")
    statements = document.get("statements") or []
    if not isinstance(statements, list) or not all(isinstance(s, str) for s in statements):
        raise ValueError("statements is not a list of text")
    age = document.get("shared_age")
    existing = document.get("existing")
    restored = document.get("restored") or []
    taken = document.get("taken") or []
    if not isinstance(restored, list) or not isinstance(taken, list) or \
            not all(isinstance(pair, list) and len(pair) == 2 for pair in taken):
        raise ValueError("restored or taken is not a list of triggers")
    return Dropped(meta=document["meta"], canary=str(canary), frozen=bool(document.get("frozen")),
                   pending=int(document.get("pending") or 0), names=str(document.get("names") or ""),
                   statements=tuple(statements), role=str(document.get("role") or "admin"),
                   error=str(document["error"]) if document.get("error") is not None else None,
                   shared_age=float(age) if isinstance(age, (int, float)) else None,
                   schema=str(document.get("schema") or ""), cluster=str(document.get("cluster") or ""),
                   existing=str(existing) if isinstance(existing, str) and existing else None,
                   restored=tuple(str(name) for name in restored),
                   taken=tuple((str(pair[0]), str(pair[1])) for pair in taken))


class PendingTriggers(ReplicatorError):
    """The drop's refusal while saved trigger definitions have not been restored: the drop would
    lose them. It carries their names, so that the teardown says it in its own words, with a
    command for a person (finding F9). On a database dfr did not make (``existing``) also the
    statements file that holds them for its owner (``file``) and why each could not be created
    as its definer (``reasons``, NC-64)."""

    def __init__(self, what: str, *, names: Sequence[str], frozen: bool, existing: Optional[str] = None,
                 file: Optional[str] = None, reasons: Optional[Mapping[str, str]] = None, **kwargs: Any) -> None:
        super().__init__(what, **kwargs)
        self.names = tuple(names)
        self.frozen = frozen
        self.existing = existing
        self.file = file
        self.reasons = dict(reasons or {})


# --------------------------------------------------------------------------- a database dfr did not make
#
# target.existing (batch F; the no-clone spec's NC-61, NC-64 to NC-66): the drop leaves another
# setup's _dfr_meta, never drops a saved trigger whose statement is not in the statements file,
# and on PostgreSQL drops nothing that an object outside _dfr_meta depends on.

PENDING_STATEMENTS = "pending-triggers-{stem}.sql"      # in the state directory, 0600, the service user's
DEPENDENTS_NOTE = f"their owner drops or moves them; dfr drops nothing outside {META_SCHEMA}"
_LOCK_SECONDS = 10                      # the PostgreSQL drop's lock on _dfr_meta's tables
# The objects outside _dfr_meta that depend on one inside it, which DROP SCHEMA … CASCADE would
# drop too (NC-65): a relation (a view's rule, a table's foreign key, column default, column type,
# trigger or row security policy), a type (a domain over one inside, or a domain constraint), or
# a function. Not an internal dependency (deptype 'i'): a table's own TOAST table in pg_toast, its
# row and array types, a view's own rule; they go with the object they belong to (F-1: every
# _dfr_meta table's TOAST table refused every drop).
_DEPENDENTS = """WITH inside(classid, oid) AS (
  SELECT 'pg_class'::regclass::oid, c.oid FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s
  UNION ALL
  SELECT 'pg_type'::regclass::oid, t.oid FROM pg_type t
    JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = %s
  UNION ALL
  SELECT 'pg_proc'::regclass::oid, p.oid FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s
), dependents AS (
  SELECT DISTINCT d.classid, d.objid FROM pg_depend d
    JOIN inside i ON i.classid = d.refclassid AND i.oid = d.refobjid
   WHERE d.deptype <> 'i'
)
SELECT dn.nspname || '.' || dc.relname
       || COALESCE(' (' || COALESCE(con.conname, tg.tgname, pol.polname) || ')', '') FROM dependents d
  LEFT JOIN pg_rewrite rw ON d.classid = 'pg_rewrite'::regclass::oid AND rw.oid = d.objid
  LEFT JOIN pg_constraint con ON d.classid = 'pg_constraint'::regclass::oid AND con.oid = d.objid
  LEFT JOIN pg_attrdef ad ON d.classid = 'pg_attrdef'::regclass::oid AND ad.oid = d.objid
  LEFT JOIN pg_trigger tg ON d.classid = 'pg_trigger'::regclass::oid AND tg.oid = d.objid
  LEFT JOIN pg_policy pol ON d.classid = 'pg_policy'::regclass::oid AND pol.oid = d.objid
  JOIN pg_class dc ON dc.oid = CASE WHEN d.classid = 'pg_class'::regclass::oid THEN d.objid
                                    ELSE COALESCE(rw.ev_class, NULLIF(con.conrelid, 0), ad.adrelid, tg.tgrelid,
                                                  pol.polrelid) END
  JOIN pg_namespace dn ON dn.oid = dc.relnamespace
  WHERE dn.nspname NOT IN (%s, 'pg_toast')
UNION
SELECT tn.nspname || '.' || ty.typname || COALESCE(' (' || con.conname || ')', '') FROM dependents d
  LEFT JOIN pg_constraint con ON d.classid = 'pg_constraint'::regclass::oid AND con.oid = d.objid
                             AND con.contypid <> 0
  JOIN pg_type ty ON ty.oid = CASE WHEN d.classid = 'pg_type'::regclass::oid THEN d.objid ELSE con.contypid END
  JOIN pg_namespace tn ON tn.oid = ty.typnamespace
  WHERE tn.nspname NOT IN (%s, 'pg_toast')
UNION
SELECT pn.nspname || '.' || p.proname || '()' FROM dependents d
  JOIN pg_proc p ON d.classid = 'pg_proc'::regclass::oid AND p.oid = d.objid
  JOIN pg_namespace pn ON pn.oid = p.pronamespace
  WHERE pn.nspname <> %s
ORDER BY 1"""


def pending_statements_path(state_dir: Path, config_path: Optional[str] = None) -> Path:
    """``<state_dir>/pending-triggers-<stem>.sql``: the stem of the configuration's file (default
    the last one loaded, else ``config``), so that a rehearsal's statements are its own."""
    return Path(state_dir) / PENDING_STATEMENTS.format(stem=host_state.config_stem(config_path))


def _statement_block(item: triggers.SavedTrigger) -> str:
    """One saved trigger as its owner creates it in the mysql client: its schema, its sql_mode
    (when the saved one is a list of mode names) and its statement between ``DELIMITER ;;``
    lines, after ``-- <trigger> on <table>, definer <definer>: create it as that account``."""
    schema_name = item.name.split(".", 1)[0]
    mode = (f"SET SESSION sql_mode = '{item.sql_mode}';" if triggers._SQL_MODE.fullmatch(item.sql_mode)
            else "-- its saved sql_mode is not a list of mode names: set the one it needs")
    return "\n".join([f"-- {item.name} on {item.table_key}, definer {item.definer or 'not named'}: create it as that "
                      "account", f"USE {triggers._q(schema_name)};", mode, "DELIMITER ;;", f"{item.statement};;",
                      "DELIMITER ;", ""])


def statements_hold(path: Path, items: Sequence[triggers.SavedTrigger]) -> bool:
    """Whether the statements file is a regular file (no symlink) that holds every one of ``items``'
    statements as it was saved (NC-64): only then is it their copy."""
    try:
        if path.is_symlink() or not path.is_file():
            return False
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return False
    return all(item.statement in text for item in items)


def write_statements(path: Path, existing: str, items: Sequence[triggers.SavedTrigger]) -> None:
    """The statements file of ``items`` (NC-64): 0600, written whole. ``ReplicatorError`` when it
    cannot be written: nothing is dropped without it."""
    from ..envfile import atomic_write

    head = [f"-- dsql-fallback-replicator: the saved triggers of {existing} that dfr did not create again.",
            f"-- {existing}'s owner creates each as its definer, in this order (mysql client), then takes the",
            "-- host part down again (dfr teardown). Their only other copy is _dfr_meta.saved_objects.", ""]
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        atomic_write(path, ("\n".join(head) + "\n".join(_statement_block(item) for item in items)).encode("utf-8"),
                     mode=0o600, owner=(os.geteuid(), os.getegid()))
    except OSError as exc:
        raise ReplicatorError(f"{META_SCHEMA} not dropped: the statements of its saved triggers could not be written "
                              f"to {path}", why=str(exc),
                              action="nothing was dropped; once the state directory can be written, run it again",
                              exit_code=ExitCode.RUNTIME_ERROR) from exc


def other_setup(cfg: ReplicatorConfig, db: TargetDb) -> Optional[str]:
    """What makes ``_dfr_meta`` another replication setup's (NC-61, NC-66): its stream identity
    names another DSQL cluster or target engine (``DSQL cluster, target engine``). None when it is
    this one's, or when it cannot say (no identity yet, an older store)."""
    from ..meta import stream_identity

    try:
        stored = stream_identity.read_identity(db)
    except ReplicatorError:
        stored = None
    except Exception:  # noqa: BLE001 - no identity table (an older store): not known as another's
        stored = None
    db.rollback()
    if stored is None:
        return None
    differ = [what for what, there, here in (("DSQL cluster", stored.dsql_cluster_id, cfg.source.cluster_id),
                                             ("target engine", stored.target_engine, cfg.target.engine))
              if there != here]
    return ", ".join(differ) or None


def other_setup_error(what: str, *, by: str = "teardown") -> ReplicatorError:
    """The refusal of another setup's ``_dfr_meta`` (NC-66): exit 2, nothing changed."""
    return ConfigError(f"this {META_SCHEMA} belongs to another replication setup ({what}): {by} leaves it; that "
                       "setup's own teardown drops it",
                       action="nothing was changed; one replication setup per database (runbook, Using an "
                              "existing database)")


def _pending_existing(existing: str, pending: Sequence[triggers.SavedTrigger], path: Path, *, frozen: bool,
                      shared: bool, teardown: bool, reasons: Optional[Mapping[str, str]] = None) -> PendingTriggers:
    """The refusal of saved triggers not created again on a database dfr did not make (NC-64):
    their statements are in ``path``. The teardown's (``teardown``) says it in its own words and
    offers no ``--force``; ``admin state drop``'s names ``--force``, which then finds the file."""
    names = [t.name for t in pending]
    one = len(names) == 1
    if teardown:
        what = (f"{META_SCHEMA} not dropped: {count(len(names), 'saved trigger')} could not be created as "
                f"{'its definer' if one else 'their definers'} ({listed(names, 5)}); "
                f"{'its statement is' if one else 'their statements are'} in {path}")
        return PendingTriggers(what, names=names, frozen=frozen, existing=existing, file=str(path), reasons=reasons,
                               # The file named once, in the headline (F-UX-19: one number).
                               action=f"{existing}'s owner creates {'it as that account' if one else 'them as those accounts'}"
                                      " from that file, then take the host part down again")
    them = "it" if one else "them"
    return PendingTriggers(
        f"{count(len(names), 'saved trigger definition')} {'was' if one else 'were'} never restored: "
        + listed(names, 5), names=names, frozen=frozen, existing=existing, file=str(path),
        why=f"{'its statement is' if one else 'their statements are'} in {path}, and in {META_SCHEMA}.saved_objects",
        action=f"{existing}'s owner creates {them} as {'its definer' if one else 'their definers'} from that file; "
               f"or drop {them} for good, and that file is then {'its' if one else 'their'} only copy",
        commands=(_drop_command(frozen, True, shared, yes=True),))


def _pg_drop_existing(db: TargetDb) -> None:
    """The PostgreSQL drop on a database dfr did not make (NC-65), in one transaction: every
    ``_dfr_meta`` table locked ACCESS EXCLUSIVE (at most ``_LOCK_SECONDS``), then the objects
    outside it that depend on it; with any, rolled back and refused, else ``DROP SCHEMA …
    CASCADE``, which then drops only ``_dfr_meta``'s own objects."""
    d = db.dialect
    try:
        db.execute(f"SET LOCAL lock_timeout = '{_LOCK_SECONDS}s'")
        tables = [str(row[0]) for row in db.fetchall(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') ORDER BY 1", (META_SCHEMA,))]
        if tables:
            db.execute("LOCK TABLE " + ", ".join(f"{d.ident(META_SCHEMA)}.{d.ident(t)}" for t in tables)
                       + " IN ACCESS EXCLUSIVE MODE")
        found = [str(row[0]) for row in db.fetchall(_DEPENDENTS, (META_SCHEMA,) * _DEPENDENTS.count("%s"))]
    except Exception as exc:
        db.rollback()
        if "lock timeout" in str(exc):
            raise ReplicatorError(f"{META_SCHEMA} not dropped: its tables waited {_LOCK_SECONDS}s for a lock",
                                  why=_message(exc), action="nothing was dropped; run it again when nothing uses "
                                  f"{META_SCHEMA}") from exc
        raise
    if found:
        db.rollback()
        raise ReplicatorError(f"{META_SCHEMA} not dropped: {count(len(found), 'object')} outside it "
                              f"{'depends' if len(found) == 1 else 'depend'} on it ({listed(found, 10)})",
                              action=DEPENDENTS_NOTE, exit_code=ExitCode.RUNTIME_ERROR)
    db.execute(f"DROP SCHEMA {d.ident(META_SCHEMA)} CASCADE")
    db.commit()


def _message(exc: BaseException) -> str:
    text = getattr(exc, "what", None) or str(exc).strip() or type(exc).__name__
    return text.splitlines()[0][:300]


def _cluster_gone(cfg: ReplicatorConfig, services: Services) -> bool:
    """Whether DSQL says the cluster does not exist (ListStreams answers ResourceNotFound, which
    the host's policy allows): its canary went with it. A DSQL cluster deleted during the incident
    the rollback was for never answers again, and the drop, then the teardown, stopped at it every
    time (the 2026-12-07 output review, finding F2). False when it cannot tell."""
    exists = getattr(getattr(services, "aws", None), "cluster_exists", None)
    if exists is None:
        return False
    try:
        return exists(cfg.source.cluster_id) is False
    except Exception:  # noqa: BLE001 - not known to be gone: the drop says DSQL did not answer
        return False


def _find_canary(cfg: ReplicatorConfig, services: Services) -> tuple[CanaryFound, Optional[TargetDb]]:
    """Read over the replicator's own DSQL connection: its role sees the canary schema (it was
    granted USAGE on it, or it is admin). The connection stays open for the drop. When DSQL does
    not answer, whether its cluster still exists (``_cluster_gone``)."""
    name = cfg.source.canary_schema
    try:
        dsql = services.open_dsql(cfg)
    except Exception as exc:  # noqa: BLE001 - DSQL out of reach must not keep _dfr_meta from going
        if _cluster_gone(cfg, services):
            return CanaryFound(name, gone=True), None
        return CanaryFound(name, error=_message(exc)), None
    try:
        tables = {str(row[0]) for row in dsql.fetchall(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (name,))}
        dsql.rollback()
        found = dsql.fetchone("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (name,))
        dsql.rollback()
    except Exception as exc:  # noqa: BLE001 - as above
        dsql.close()
        return CanaryFound(name, error=_message(exc)), None
    left = found is not None and name != "public" and not (tables - {CANARY_TABLE})
    return CanaryFound(name, table=CANARY_TABLE in tables, schema_left=left), dsql


def _watch_canary(cfg: ReplicatorConfig, found: CanaryFound, dsql: Optional[TargetDb], out: TextIO) -> CanaryFound:
    """Whether another replicator writes the canary row: replicators on one DSQL cluster with the
    same canary_schema share it (id 1). This replicator is stopped (the lease is not held), so a
    change seen now is another's. A row written within the window is watched for one window:
    either it stopped moments ago, or another replicator writes it every
    canary_interval_seconds. One that writes less often, or is stopped for now, is not seen: its
    writer fails until init creates the table again. A canary_schema of each replicator's own is
    no way out: the replicator takes every _dfr_canary change of the cluster as its own
    (apply/batch.py) and keeps the largest seq, so separate counters stall the one that is
    behind."""
    if dsql is None or found.error is not None or not found.table or found.shared_age is not None:
        return found
    window = cfg.evidence.canary_interval_seconds + WATCH_MARGIN_SECONDS
    sql = f"SELECT seq, written_at, now() FROM {found.schema}.{CANARY_TABLE} WHERE id = 1"

    def read() -> Optional[tuple[int, float]]:
        assert dsql is not None
        row = dsql.fetchone(sql)
        dsql.rollback()                  # a new transaction each time, to see the next write
        if row is None:
            return None
        written_at, now = row[1], row[2]
        age = (now - written_at).total_seconds() if isinstance(written_at, datetime) else 0.0
        return int(row[0]), age

    try:
        first = read()
        if first is None or first[1] > window:
            return found
        out.write(_said(f"the DSQL canary was written {format_duration(max(first[1], 0))} ago: watching it for "
                        f"{format_duration(window)} for the writes of another replicator on this cluster"))
        deadline = _clock() + window
        while _clock() < deadline:
            _sleep(1)
            later = read()
            if later is None:
                return found
            if later[0] != first[0]:
                return replace(found, shared_age=max(later[1], 0.0))
    except Exception as exc:  # noqa: BLE001 - not known to be unshared: keep it and say to run again
        return replace(found, error=_message(exc))
    return found


def _shared(schema: str, age: Optional[float]) -> str:
    return (f"another replicator on this DSQL cluster writes {schema}.{CANARY_TABLE} (it changed "
            f"{format_duration(age or 0)} ago, while this replicator is stopped)")


def _canary_line(found: CanaryFound, role: str, command: str, cluster: str, *, color: bool = False) -> str:
    """The canary's line of the drop's preview. A shared canary's override is a command on a line
    of its own: bold with ``color``, after its indent, as every command a person copies (R-A; F4 of
    the review of 2026-12-08)."""
    if found.gone:
        return f"  the DSQL canary: gone with the deleted DSQL cluster {cluster}"
    if found.error is not None:
        return f"  the DSQL canary: not checked, DSQL did not answer ({found.error})"
    if found.shared_age is not None:
        return (f"  the DSQL canary: kept, {_shared(found.schema, found.shared_age)}\n"
                "    drop it with the last replicator on this cluster; to drop it anyway:\n"
                f"    {paint(command, 'bold', enabled=color)}")
    if not found.statements:
        return "  the DSQL canary: nothing left to drop"
    how = ("over the replicator's connection, as admin" if role == "admin" else
           f"source.database_role is {role}: the statements for the DSQL admin role are printed")
    return f"  the DSQL canary: {found.names} ({how})"


def _drop_impact(db: Optional[TargetDb], pending: Sequence[triggers.SavedTrigger], frozen: bool,
                 found: CanaryFound, role: str, cluster: str, *, color: bool = False,
                 only_copy: Optional[Path] = None) -> list[str]:
    """What `drop` removes, counted before anything changes (``color``: the screen's decision).
    ``only_copy``: the statements file that holds the saved triggers of a database dfr did not
    make (NC-64), once ``_dfr_meta`` is gone."""
    lines = []
    if db is None:
        lines.append(f"  nothing on the target: {META_SCHEMA} does not exist")
    else:
        letters = dlq.pending_count(db)
        held, _ = hold.count(db)
        incomplete = ledger.counts(db).get("incomplete", 0)
        shards = len(checkpoint.load_progress(db))
        row = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('cutback_log')}")
        logged = int(row[0]) if row else 0
        db.rollback()
        lines.append(f"  {META_SCHEMA} on the target: the position of {count(shards, 'shard')}, every watermark, "
                     "the catalogs, the verification record and the rollback log (applies, dry runs, unfreezes): "
                     + count(logged, "entry", "entries"))
        if letters or held or incomplete:
            lines.append(f"  lost for good: {_lost(letters, held, incomplete)}: changes the target never got, kept "
                         "nowhere else")
        if pending and only_copy is not None:
            lines.append(f"  {count(len(pending), 'unrestored trigger definition')} "
                         f"({listed([t.name for t in pending], 5)}): their only copy is {only_copy}")
        elif pending:
            lines.append(f"  {count(len(pending), 'unrestored trigger definition')}: "
                         + listed([t.name for t in pending], 5))
        if frozen:
            lines.append("  the freeze record (see the warning above)")
    lines += _canary_line(found, role, _drop_command(frozen, bool(pending), True).text, cluster,
                          color=color).splitlines()
    if db is not None:
        lines.append(f"  then the drop is recorded in {host_state.DROP_MARKER} (the start of replication reads it)")
    return lines


def _drop_command(frozen: bool, pending: bool, shared: bool = False, *, yes: bool = False) -> Command:
    """``dfr admin state drop`` with the flags the drop needs. ``yes``: with ``--yes``, confirmed
    (S4): the preview's ``next:`` without a terminal, and a refusal shown to someone who gave
    ``--yes``. Otherwise a person's command: in a terminal ``yes`` confirms all of it."""
    words = ["admin", "state", "drop", *(["--yes"] if yes else []), *(["--drop-freeze"] if frozen else []),
             *(["--force"] if pending else []), *(["--drop-shared-canary"] if shared else [])]
    return replace(dfr(*words), confirmed=yes)


def _drop_canary(found: CanaryFound, dsql: Optional[TargetDb], role: str) -> dict[str, Any]:
    """Drop the canary as admin, or leave its statements to the admin role: what became of it, as
    ``Dropped``'s canary fields. Nothing printed here: ``drop_lines`` says it, after the drop."""
    if found.gone:
        return {"canary": "gone"}
    if found.error is not None:
        return {"canary": "unchecked", "error": found.error}
    if found.shared_age is not None:
        return {"canary": "kept", "shared_age": found.shared_age}
    if not found.statements:
        return {"canary": "none"}
    if role != "admin":
        return {"canary": "left", "names": found.names, "statements": tuple(found.statements)}
    assert dsql is not None
    for statement in found.statements:
        try:
            dsql.execute(statement)       # DDL commits on its own in DSQL: one statement per transaction
            dsql.commit()
        except Exception as exc:  # noqa: BLE001 - the drop goes on; run again, it drops what is left
            dsql.rollback()
            return {"canary": "failed", "error": f"{statement} failed: {_message(exc)}"}
    return {"canary": "dropped", "names": found.names}


def meta_with(done: Dropped, *, pending_word: str = "unrestored") -> str:
    """`` (with the freeze record)``: what went with ``_dfr_meta``. ``pending_word``: the
    teardown says a pending definition is a *saved* one, as its preview does."""
    gone = [count(done.pending, f"{pending_word} trigger definition")] if done.pending else []
    if done.frozen:
        gone.append("the freeze record")
    return f" (with {' and '.join(gone)})" if gone else ""


def canary_text(done: Dropped) -> str:
    """What became of the DSQL canary, as the drop and the teardown say it."""
    return {
        "dropped": f"the DSQL canary dropped ({done.names})",
        "none": "the DSQL canary: nothing left to drop",
        "gone": f"the DSQL canary went with the deleted DSQL cluster {done.cluster}",
        "left": f"the DSQL canary is left to the DSQL admin role (source.database_role is {done.role})",
        "kept": f"the DSQL canary is kept: {_shared(done.schema, done.shared_age)}",
        "unchecked": f"the DSQL canary was not checked: DSQL did not answer ({done.error})",
        "failed": f"the DSQL canary is not dropped: {done.error}",
    }[done.canary]


LEFT_NOTE = "as admin in DSQL, run each statement on its own"


def sql_lines(statement: str) -> list[str]:
    """``statement;`` at indent 4; past 76 columns (a source.canary_schema of up to 63
    characters made ``DROP TABLE`` 91, V6c of the review of 2026-12-08) its last word, the name,
    on a line of its own at indent 6: one word, as the 76-column rule lets a line be. psql and
    the DSQL console read a statement up to its ``;``."""
    line = f"    {statement};"
    if len(line) <= 76:
        return [line]
    head, name = statement.rsplit(" ", 1)
    return [f"    {head}", f"      {name};"]


def statement_lines(done: Dropped, *, indent: int = 2) -> list[str]:
    """The statements left to the DSQL admin role under a ``→`` note at ``indent`` (the text's
    column above it), each on a line of its own at indent 4, as a remedy's commands are: at
    indent 4 alone they read as the wrapped text around them (the review of the K6 patch). A
    long one goes on with its name at indent 6 (``sql_lines``)."""
    if done.canary != "left":
        return []
    return [f"{' ' * indent}→ {LEFT_NOTE}:", *(line for statement in done.statements for line in sql_lines(statement))]


def again_note(done: Dropped) -> Optional[str]:
    """When the drop is to run again (it drops only what is left), when the canary may be left."""
    if done.canary == "unchecked":
        return "once DSQL answers, run it again"
    if done.canary == "failed":
        return "once the cause is fixed, run it again"
    return None


def drop_record_lines(done: Dropped) -> list[str]:
    """Each thing the drop did, one line each as the teardown's steps say them (``the DSQL canary
    dropped``, ``_dfr_meta dropped``; X13): the record's rendering, above the screen's next:."""
    lines = _lines(canary_text(done)) + statement_lines(done)
    lines.append(f"{META_SCHEMA} dropped{meta_with(done)}" if done.meta else
                 f"{META_SCHEMA} does not exist: nothing to drop on the target")
    return lines


def drop_lines(done: Dropped, *, color: bool = False, record: bool = True) -> list[str]:
    """The drop's own screen, after the drop (conventions' skeleton): line 1 what it did, a row
    only for what the user must see, and the one next: when something is left to do. A canary
    DSQL did not let it check or drop is a stop at the canary, its cause a row when DSQL gave one;
    a canary left to the DSQL admin role is its statements under next:; a canary another
    replicator writes stays, the override under next:. ``record``: line 1 is the record's."""
    meta = f"{META_SCHEMA} dropped" if done.meta else None
    note = again_note(done)
    if note is not None:
        cause = "DSQL did not answer" if done.canary == "unchecked" else "its drop failed"
        lines = [state_line("stopped at the DSQL canary", cause, color=color, record=record)]
        if done.canary == "failed" and done.error:
            lines.append(blocker_row(done.error, color=color))
        lines += stop_rows(f"{meta}{meta_with(done)}" if meta else None)
        return lines + ["", *next_block(note, _drop_command(False, False), color=color)]
    dropped = done.canary == "dropped"
    what = (f"{META_SCHEMA} and the DSQL canary dropped" if meta and dropped else meta if meta
            else "the DSQL canary dropped" if dropped else None)
    if what is not None:
        lines = [state_line("done", [what + meta_with(done), what], color=color, record=record)]
    elif done.canary == "kept":
        lines = [state_line("nothing to do", "the DSQL canary is kept (another replicator writes it)", color=color,
                            record=record)]
    elif done.canary == "left":
        lines = [state_line("nothing to do", "the DSQL canary is left to the DSQL admin role", color=color,
                            record=record)]
    else:
        lines = [state_line("nothing to do", f"{META_SCHEMA} does not exist", color=color, record=record)]
    if done.canary == "kept":
        if what is not None:
            lines.append(look_row(f"the DSQL canary is kept: {_shared(done.schema, done.shared_age)}",
                                  color=color))
        return lines + ["", *next_block("once no other replicator writes it, drop the DSQL canary",
                                        _drop_command(False, False, True), color=color)]
    if done.canary == "left":
        block = [line[4:] for statement in done.statements for line in sql_lines(statement)]
        return lines + ["", *next_block(LEFT_NOTE, where="admin shell", block=block, color=color)]
    return lines


def say_dropped(out: TextIO, done: Dropped, *, color: bool = False) -> None:
    """The drop's screen to ``out``; its record keeps each thing it did (``drop_record_lines``)
    above the same next:, and a stop at the canary ends with the dim details: line."""
    screen = drop_lines(done, color=color)
    plain = drop_lines(done, record=False) if color else screen
    rest = plain[next((i for i, line in enumerate(plain) if not line), len(plain)):]
    activity.show(out, "\n".join(screen) + "\n", full="\n".join([plain[0], *drop_record_lines(done), *rest]) + "\n")
    if not done.canary_done:
        say_details(out, color=color)


def _mark_dropped(cfg: ReplicatorConfig, services: Services, state_dir: Optional[Path], *, frozen: bool) -> Path:
    """The drop marker (S12), written only after ``_dfr_meta`` was dropped: when, who, whether the
    freeze record went with it, and this target. ``ReplicatorError`` when it cannot be written:
    the drop is done, but ``dfr start`` and ``startup_plan`` would not know of it."""
    directory = Path(state_dir or getattr(services, "state_dir", None) or default_state_dir())
    target = cfg.target
    marker = host_state.DropMarker(dropped_at=datetime.now(timezone.utc), by=activity.who(), frozen=frozen,
                                   host=target.host, port=target.effective_port, database=target.database)
    try:
        # Out of the service, the state directory may not exist yet (the sentinel makes it the same way).
        directory.mkdir(parents=True, exist_ok=True)
        return host_state.write_drop_marker(directory, marker)
    except OSError as exc:
        raise ReplicatorError(
            f"{META_SCHEMA} is dropped, but the drop marker {directory / host_state.DROP_MARKER} could not be "
            "written", why=str(exc),
            action="the start of replication does not know the state was dropped"
                   + (" while frozen: the target holds the application's writes" if frozen else "")
                   + "; do not start replication on this target before a first init") from exc


def drop_canary(cfg: ReplicatorConfig, services: Services, *, out: TextIO) -> Dropped:
    """The DSQL canary alone, as a confirmed drop takes it (watched for another replicator's
    writes, dropped as admin or left to the DSQL admin role); the target is never opened. For a
    second ``dfr teardown`` whose record says the canary was not checked, or a statement failed
    (the review of the K6 patch): ``_dfr_meta`` is gone then, or someone has made it again since,
    and only the drop of a person who asks for it may take that one."""
    found, dsql = _find_canary(cfg, services)
    try:
        found = _watch_canary(cfg, found, dsql, out)
        return Dropped(meta=False, role=cfg.source.database_role, schema=cfg.source.canary_schema,
                       cluster=cfg.source.cluster_id, **_drop_canary(found, dsql, cfg.source.database_role))
    finally:
        if dsql is not None:
            dsql.close()


def run_drop(cfg: ReplicatorConfig, services: Services, *, yes: bool, force: bool, out: TextIO,
             drop_freeze: bool = False, drop_shared_canary: bool = False, stdin: TextIO = sys.stdin,
             state_dir: Optional[Path] = None, seen: Optional[Callable[[Dropped], None]] = None,
             color: bool = False, restore_triggers: bool = False, config_path: Optional[str] = None,
             counted: Optional[int] = None) -> int:
    """Drop ``_dfr_meta`` and the DSQL canary init made. Without --yes: what would go, and the one
    command with every flag it needs. Run again, it drops only what is left. A canary another
    replicator writes is kept unless ``drop_shared_canary``. After ``_dfr_meta`` is dropped, the
    drop marker goes in ``state_dir`` (default: the services', else the service's state
    directory, as ``startup_plan`` reads it). ``seen`` gets what a confirmed drop did (the
    teardown's drop child reports it); exit 1 while the canary may be left (``canary_done``).

    On a database dfr did not make (``target.existing``, or its mode record: NC-63) it first
    refuses another setup's ``_dfr_meta`` (NC-66). The teardown's drop (``restore_triggers``)
    creates the saved triggers again as their definers; those it cannot, and with ``admin state
    drop`` every saved one, are written to the statements file (``config_path``'s stem) and refused
    (NC-64): ``--force`` drops them only once that file holds each, never a typed ``yes``. On
    PostgreSQL it drops nothing an object outside ``_dfr_meta`` depends on (NC-65). After the drop
    it removes the first init's ``existing-init.json``.

    ``counted`` (the teardown's drop child, re-test P-27): ``force`` drops unrestored trigger
    definitions only when that many are pending, the number the teardown said go; another number
    (one saved or restored since it counted) refuses as without ``force``."""
    role = cfg.source.database_role
    db = services.open_target(cfg, admin=True)
    dsql: Optional[TargetDb] = None
    directory = Path(state_dir or getattr(services, "state_dir", None) or default_state_dir())

    def said(done: Dropped) -> int:
        say_dropped(out, done, color=color)
        if seen is not None:
            seen(done)
        return ExitCode.OK if done.canary_done else ExitCode.RUNTIME_ERROR

    who = {"role": role, "schema": cfg.source.canary_schema, "cluster": cfg.source.cluster_id}
    try:
        exists = schema.schema_version(db) != 0
        db.rollback()
        frozen = False
        pending: list[triggers.SavedTrigger] = []
        existing: Optional[str] = None
        if exists:
            state = lease.read_state(db)
            db.rollback()
            _refuse_while_running(state, "drop")
            _refuse_in_progress(db, "drop")
            frozen = state.frozen_at is not None
            existing = init_record.effective_existing(cfg, db)
            if existing is not None:
                other = other_setup(cfg, db)
                if other is not None:
                    raise other_setup_error(other, by="teardown" if restore_triggers else "the drop")
            pending = list(triggers.saved(db, pending_only=True))
            db.rollback()
        statements = pending_statements_path(directory, config_path)
        if existing is not None and pending and not restore_triggers and not (force and statements_hold(statements,
                                                                                                         pending)):
            # admin state drop on a database dfr did not make (NC-64): the statements are written
            # first, and --force drops them only once that file holds each; a typed yes never does.
            write_statements(statements, existing, pending)
            raise _pending_existing(existing, pending, statements, frozen=frozen, shared=drop_shared_canary,
                                    teardown=False)
        found, dsql = _find_canary(cfg, services)
        if not exists and found.error is None and not found.statements:
            left = (f"the DSQL canary went with the deleted DSQL cluster {cfg.source.cluster_id}" if found.gone
                    else "no DSQL canary is left")
            out.write(state_line("nothing to do", [f"{META_SCHEMA} does not exist and {left}",
                                                   f"{META_SCHEMA} does not exist, nor does the DSQL canary"],
                                 color=color) + "\n")
            if seen is not None:
                seen(Dropped(meta=False, canary="gone" if found.gone else "none", **who))
            return ExitCode.OK
        watch = not drop_shared_canary      # once: it may watch the canary row for a while
        if not exists and watch:
            found, watch = _watch_canary(cfg, found, dsql, out), False
            if found.shared_age is not None:
                return said(Dropped(meta=False, **who, **_drop_canary(found, dsql, role)))
        if frozen:
            # It used to drop with --yes alone, with a note printed once the drop was decided.
            out.write(DROP_FROZEN_WARNING + "\n")
        if not yes:
            if watch:
                found, watch = _watch_canary(cfg, found, dsql, out), False
            canary = bool(found.statements) or found.error is not None
            # With a dedicated role the DSQL admin role drops the canary: the drop prints its statements.
            printed = canary and role != "admin" and found.error is None
            gone = [what for what, there in ((META_SCHEMA, exists), ("the DSQL canary", canary and not printed))
                    if there]
            verdict = ("admin state drop would " + ("drop " + " and ".join(gone) if gone else "")
                       + (" and " if gone and printed else "")
                       + ("print the statements that drop the DSQL canary" if printed else ""))
            report = _preview("drop", verdict, _drop_impact(db if exists else None, pending, frozen, found, role,
                                                            cfg.source.cluster_id, color=color,
                                                            only_copy=statements if existing and pending else None))
            # The one command with every flag it needs; in a terminal, yes confirms all of it.
            offer = ("drop all of it" if pending or frozen else "drop them" if len(gone) > 1 else "drop it" if gone
                     else "print them")
            ask = Ask("yes", confirm_question("yes", offer),
                      (_drop_command(frozen, bool(pending), drop_shared_canary, yes=True),),
                      again=(_drop_command(False, False, drop_shared_canary),))
            stopped = _asked(report, ask, yes=False, out=out, stdin=stdin, color=color)
            if stopped is not None:
                return stopped
            if exists:
                _still_stopped(db, "drop", frozen=frozen)
            # A database dfr did not make: --force only as typed, its statements file checked (NC-64).
            drop_freeze, force = drop_freeze or frozen, force or (bool(pending) and existing is None)
        if frozen and not drop_freeze:
            # Every flag the drop needs in one message: with rollback.restore_triggers: false the
            # saved definitions of a frozen target stay pending for good.
            also = bool(pending) and not force
            raise ReplicatorError(
                "`admin state drop` refused: replication is frozen by rollback",
                why=f"dropping {META_SCHEMA} removes the freeze record with it (see the warning above)"
                    + (f"; --force also drops {count(len(pending), 'unrestored trigger definition')} for good"
                       if also else ""),
                action="if replication is never to run on this target again",
                commands=(_drop_command(True, bool(pending), drop_shared_canary, yes=True),))
        restored: list[triggers.RestoreAction] = []
        if existing is not None and pending and restore_triggers:
            # The teardown's drop (NC-45, NC-64): each saved trigger created again as its definer;
            # those it cannot keep _dfr_meta, their statements in the file for the owner.
            restored = triggers.restore(db, keep_definer=True)
            pending = list(triggers.saved(db, pending_only=True))
            db.rollback()
            if pending:
                write_statements(statements, existing, pending)
                reasons = {r.trigger: r.error for r in restored if not r.restored and r.error}
                raise _pending_existing(existing, pending, statements, frozen=frozen, shared=drop_shared_canary,
                                        teardown=True, reasons=reasons)
        if pending and not (force and counted in (None, len(pending))):
            # Not rollback --apply as the way out: on a target being taken down it would freeze it
            # and log a rollback that never happened. It is the way back only when the application
            # moves to this target (a frozen target has rolled back already). One command a line.
            one = len(pending) == 1
            them = "it" if one else "them"
            # Not "only in _dfr_meta": the original may have them, which no one can check (re-test P-27).
            why = f"the drop loses {'its saved definition' if one else 'their saved definitions'}"
            if not frozen:
                does = f"re-creates {them}" if cfg.rollback.restore_triggers else f"prints {them} for a DBA to create"
                why += (f"\nif the application moves to this target instead, roll back, which {does}:\n"
                        "dfr rollback")
            names = [t.name for t in pending]
            raise PendingTriggers(
                f"{count(len(pending), 'saved trigger definition')} {'was' if one else 'were'} never "
                "restored: " + listed(names, 5),
                names=names, frozen=frozen, why=why,
                action=f"to drop {them} for good" if frozen else f"if the target is taken down too, drop {them} "
                                                                 "for good",
                commands=(_drop_command(frozen, True, drop_shared_canary, yes=True),))
        if watch:
            found = _watch_canary(cfg, found, dsql, out)    # after the refusals, which need no wait
        if existing is not None and exists and not db.dialect.is_mysql:
            # Before the canary: a dependent outside _dfr_meta refuses with nothing dropped (NC-65).
            _pg_drop_existing(db)
        canary = _drop_canary(found, dsql, role)
        more: dict[str, Any] = {} if existing is None else {
            "existing": existing, "restored": tuple(r.trigger for r in restored if r.restored and not r.taken),
            "taken": tuple((r.trigger, r.table_key) for r in restored if r.taken)}
        done = Dropped(meta=exists, frozen=frozen, pending=len(pending) if exists else 0, **who, **canary, **more)
        if exists:
            d = db.dialect
            if existing is None or d.is_mysql:
                db.execute(f"DROP DATABASE {d.ident(META_SCHEMA)}" if d.is_mysql
                           else f"DROP SCHEMA {d.ident(META_SCHEMA)} CASCADE")
                db.commit()
            if existing is not None:
                host_state.remove_existing_init(directory, config_path)
            try:
                _mark_dropped(cfg, services, state_dir, frozen=frozen)
            except ReplicatorError:
                # What is dropped, then why no marker: the error's line is the record's line 1.
                out.write("\n".join(drop_lines(done, color=color, record=False)) + "\n")
                raise
        return said(done)
    finally:
        if dsql is not None:
            dsql.close()
        db.close()
