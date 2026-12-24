# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``init``: validate, prepare ``_dfr_meta``, record the stream identity, cache the DSQL catalog,
derive the mapping and check the baseline, then judge as the replicator would whether it starts.
Safe to re-run (1-10). Replication starts only after an init without failed items; once it has
started a later init cannot take that away (design D47).

Independent checks all run so the operator sees every problem at once (2-2). Each target check runs
on its own: one check's SQL error becomes its labeled item and the others go on. Checks that need an
earlier step (the state store needs a target connection) are skipped when that step failed.

The end of init is the replicator's own start judgement (``startup_plan``), made as its account and
as if this init's record were already written: when init passes, ``dfr start`` starts replication.
Its failures are init's failures. The items init reports itself (the state store, the stream
identity, the mapping, the triggers) are not repeated from it.

First init (no shard consumed yet) only:
- ``--confirm-migration-complete`` is required (2-4-3); in a terminal init asks instead, right after
  the state store check, before the catalogs and the row counts;
- in ``declared`` baseline mode the row counts of every replicated table are compared between
  DSQL and the target; a difference fails unless ``--accept-row-count-mismatch`` (12-8);
- the first init records the target's identity, and, when ``target.host`` came from the clone's
  drop-in, checks that it reaches the clone ``dfr setup clone`` made (D5).

Tables that cannot be replicated fail the mapping item, unless ``--exclude-unsupported-tables``:
init then records them in ``status_cache`` (``EXCLUDED_AT_INIT_KEY``), as it records accepted row
count differences, and the replicator, rollback, ``dfr tables``, status and verify leave them out. A
later init keeps the record without the option: a recorded table that still cannot be replicated
stays excluded, one that can leaves the record (init says so; replication that is on needs a
restart). The option adds the tables that newly cannot be replicated.

What a rollback would lose is an item that needs a look: a DSQL column the target does not have,
a new DSQL table the target does not have. A DSQL column whose target column is generated is
computed there and is only a note (D39).

A later init while DSQL is unreachable keeps the cached DSQL catalog and only warns: an upgrade
that migrates ``_dfr_meta`` must not depend on DSQL being up. After the start, an init whose only
failures are DSQL's exits 3 and keeps the record: replication does not need DSQL (D28).

On PostgreSQL, ``init`` (as the admin account that creates ``_dfr_meta``) also grants the
replicator's account DML on ``_dfr_meta`` whenever some of it is missing (D99).

The one change ``init`` makes outside ``_dfr_meta``: with ``policy.triggers: drop-and-restore``
it saves and drops the MySQL triggers of replicated tables. It does that last, and only when
every other check passed, and never on a frozen target (D95): after ``rollback --apply`` the
triggers are the application's again. The freeze is read again right before the drop, so a
rollback that froze the target while init ran is seen too.

The screen (D34): the verdict, the items that need a look with their commands, and one ``next:``
block that follows the state init found (frozen, failed items, replication on, replication not
started yet, or started and stopped since). The passed checks, the notes and the facts need
``--verbose``; ``--json`` has everything. The notices note comes last, and a failing screen leaves
it to ``--verbose`` (the 2026-12-07 output review, findings X5 and NS12). A target that does not
open leaves its own checks unrun: ``next:`` and the More line say so (F7). In a terminal the
progress is one live line on stderr, taken away before the screen; after the word only ``applying
the changes`` shows (F8, CRIT-09).

**Two phases (design S14, S33).** The check phase runs every check, the row counts included, and
writes nothing: each write becomes a ``Change`` of the would-change list (``init would change:``),
whose digest (``changes_digest``) names exactly what the apply phase may do. ``dfr check`` and
init's preview are the check phase (``phase="check"``). The apply phase runs only when no check
blocks, after the question (``run_init``'s gate), in this order: the DSQL canary, ``_dfr_meta``
(create or migrate, under its lock), the GRANTs on it, the records (the stream identity, the
exclusions, the catalogs, the baseline), the checks that need them (the replicator's account on
``_dfr_meta``, the start judgement as if recorded), the trigger drop last, then the outcome
(INIT_KEY, the target's identity). Given ``expect`` (the digest shown), it first checks again and
refuses when the list differs (``changed_since_shown``, exit 2, nothing written). An apply phase
that stops says what it wrote before it stopped and whether an earlier pass was withdrawn. A
failing check phase records nothing: it does not withdraw an earlier pass (R3).
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Literal, Optional, TextIO, TypeVar

import mysql.connector
import psycopg

from .. import host_state, version
from ..apply.errors import is_connection_loss
from ..config.model import ReplicatorConfig
from ..errors import RUN_RETRIES, ConfigError, ReplicatorError, TargetUnavailable
from ..exit_codes import ExitCode
from ..mapping.conversions import NARROWER_TIME
from ..mapping.derive import derive_mappings, merged_notes
from ..mapping.model import Classification, MappingSet
from ..redact import redact
from ..meta import init_record, lease, schema, stream_identity
from ..meta.init_record import INIT_KEY
from ..meta.schema import MIGRATE_PREFIX
from ..runnable import Command, check_command, config_set, config_show, config_unset, dfr, run_command
from ..services import Services
from ..source.aws import CdcStreamInfo, KinesisStreamInfo, find_cdc_stream
from ..source.dsql_catalog import CANARY_TABLE, collect_dsql_catalog
from ..source import retention
from ..source.dsql_rows import count_rows
from ..source.retention import cutover_command, cutover_doubt, with_margin
from ..startup import START_WOULD, StartupPlan, deadline_note, first_reads_from, startup_plan, tables_text
from ..supervisor import canary
from ..supervisor.catalog_refresh import (EXCLUDED_AT_INIT_KEY, KNOWN_TABLES, counts as table_counts, exclude_at_init,
                                          init_exclusions, known_tables, target_schemas)
from ..supervisor.gc import put_status
from ..target import identity as target_identity
from ..target import rows as target_rows
from ..target import triggers
from ..target.catalog import CatalogSnapshot, collect_target_catalog, load_catalog, save_catalog
from ..target.db import TargetDb
from ..target.dialect import META_SCHEMA
from ..target.pool import SessionSetupError, apply_session, settings_for
from ..target.server import (ServerFacts, denied_privilege, describe_missing, estimated_rows,
                             foreign_key_children, meta_tables, missing_privileges, read_account, read_server,
                             tables_with_rows)
from . import init_checks, live, prompt
from .output import Check, Checklist, cells, count, listed, listed_lines, prose_lines
from .output import when as when_text
from .prompt import GO, Ask, Gate, through
from .report import Fact, Report, render_json, render_text, verdict_text
from .startup_report import plan_checks, ran_before, reach_note, unreachable_text

__all__ = ["BASELINE_KEY", "CHANGED_SINCE_SHOWN", "INIT_KEY", "WOULD_CHANGE", "Change", "InitOptions", "change_lines",
           "changes_digest", "init_report", "meta_grants", "run_init", "would_change_section"]

_KINESIS_USABLE = {"ACTIVE", "UPDATING"}
BASELINE_KEY = "baseline"           # status_cache: what the first init found (12-8, trust report)
CONFIRM = "--confirm-migration-complete"
CONFIRM_TARGET = "--confirm-target"
RESYNC_ALL = dfr("admin", "resync", "--all")
# The remedies of a cut over time that is likely wrong (retention.cutover_doubt).
CUTOVER_SET = "set the time the clone was made, then check again"
CUTOVER_WRONG = "if the time is wrong, set the time the clone was made, then check again"
CUTOVER_OLDER = "or, for a clone that old, load every table again once replication is on"
CLONE_DROP_IN = "50-clone.yaml"     # config/layers.CLONE_DROP_IN: dfr setup clone's drop-in


def cutover_remedies(cfg: ReplicatorConfig) -> tuple[str, str, str]:
    """The remedies of a cut over time that is likely wrong (set, wrong, older): the CUTOVER_*
    constants, or on a database that exists now (target.existing) its own words by baseline.mode."""
    existing = cfg.target.existing
    if not existing:
        return CUTOVER_SET, CUTOVER_WRONG, CUTOVER_OLDER
    if cfg.baseline.mode == "snapshot":
        fine = "set a time that is not in the future (now is fine: the first load copies every row), then check again"
        return fine, fine, "or load every table again once replication is on"
    held = f"set the time {existing} last held what DSQL held, then check again"
    return held, f"if the time is wrong, {held}", "or load every table again once replication is on"

# The plan's items that init reports itself: not repeated from the plan.
PLAN_SKIP = frozenset({
    "state_store", "state_store_current", "frozen", "not_frozen", "init_not_passed", "init_passed",
    "kinesis_unreachable", "kinesis_denied", "kinesis_missing", "kinesis_error", "kinesis_ok",
    "stream_identity", "stream_replaced", "other_setup", "other_setup_existing", "stream_identity_ok",
    "config_not_checked", "config_unrecorded", "config_checked", "target_same", "target_unrecorded",
    "catalog_empty", "catalog_other_cluster", "infeasible", "mapping", "mapping_ok", "triggers", "running"})
# Items about DSQL (and its CDC API): after the start replication does not need them (D28).
DSQL_LABELS = frozenset({"DSQL", "canary", "DSQL catalog", "CDC stream"})
# What still matters on a frozen target: the state store (an upgrade migrates it) and the binlog
# setting rollback needs to re-create saved triggers the target lacks. The rest is about
# replicating from DSQL, which often fails then: DSQL is why the rollback happened.
_FROZEN_ITEMS = ("_dfr_meta", "binlog")
_RETURNING = "(runbook, Returning to DSQL after a rollback)"
# A frozen target's verdict, in check's words for the state (V2-01): ``init:`` and its outcome
# clause, painted as check's is (``output.lead``).
_FROZEN_VERDICT = "init: replication would not start: it is frozen by rollback"
# F7: a target that did not open leaves its own checks unrun; one fix may show the next items.
NOT_RUN = "target checks not run"         # the More line's: 74 columns with 1 note, 12 checks
ONCE_IT_CONNECTS = "the target's own checks run once it connects"
# After the first start (F9): the replicator's own retrying, then what to check.
RETRIES = ("the replicator retries without a limit while Kinesis holds the changes; check that the target is up "
           "and reachable from this host (security groups, DNS, the writer endpoint), then run init again")

T = TypeVar("T")


@dataclass(frozen=True)
class InitOptions:
    forward_cdc_stopped: bool = False           # --confirm-migration-complete
    accept_baseline_mismatch: bool = False      # --accept-row-count-mismatch
    allow_infeasible: bool = False              # --exclude-unsupported-tables
    strict: bool = False
    ignore_inactive_slots: bool = False         # --accept-inactive-slots
    allow_rds_superuser: bool = False           # --accept-rds-superuser
    # In a terminal, the first init asks instead of failing without --confirm-migration-complete. It is
    # given the target, which the question names.
    ask_migration_complete: Optional[Callable[[str], bool]] = None
    # dfr init in a terminal, or its preview (S14): the migration is confirmed by the word that
    # lets init change the target, so the check phase only says that it is needed.
    migration_at_question: bool = False
    # The command the remedies name to check again: init, or start for start's children (--again
    # start, S41), whose remedies are dfr start with the accept flags.
    again: Literal["init", "start"] = "init"
    # target.existing (NC-36, NC-37): --confirm-target <id>, and --accept-target-rows.
    confirm_target: Optional[str] = None
    accept_target_rows: bool = False

    def as_args(self) -> tuple[str, ...]:
        """The options given, as typed: the commands that run init again keep them (F43)."""
        flags = ((self.forward_cdc_stopped, CONFIRM), (self.accept_baseline_mismatch, "--accept-row-count-mismatch"),
                 (self.allow_infeasible, "--exclude-unsupported-tables"), (self.strict, "--strict"),
                 (self.ignore_inactive_slots, "--accept-inactive-slots"),
                 (self.allow_rds_superuser, "--accept-rds-superuser"),
                 (self.accept_target_rows, "--accept-target-rows"))
        named = (CONFIRM_TARGET, self.confirm_target) if self.confirm_target else ()
        return (*(flag for given, flag in flags if given), *named)

    def rerun(self, *, started: bool = False) -> tuple[str, ...]:
        """The words (after dfr) that check again with the options given (F43): ``init`` (in a
        terminal it asks whether the migration finished; scripts give --confirm-migration-complete
        --yes, S28), or ``start`` for start's children, which takes no --strict (S41). ``started``
        changes nothing any more: it stays for the callers."""
        del started
        flags = self.as_args()
        if self.again == "start":
            flags = tuple(flag for flag in flags if flag != "--strict")
        return (self.again, *flags)

    def check_options(self, *, started: bool = False) -> init_checks.CheckOptions:
        return init_checks.CheckOptions(self.strict, self.ignore_inactive_slots, self.allow_rds_superuser,
                                        self.rerun(started=started), accept_target_rows=self.accept_target_rows)

    @property
    def checks(self) -> init_checks.CheckOptions:
        return self.check_options()


# ----------------------------------------------------------------------------- what init would change (S33)

WOULD_CHANGE = "init would change:"
CHANGED_SINCE_SHOWN = "changed_since_shown"     # data.code of an apply phase refused for its digest
IN_DSQL = "DSQL"                                # Change.where of the DSQL canary; any other: TargetConfig.place
NAMES_SHOWN = 5                                 # names of a change on the default screen


@dataclass(frozen=True)
class Change:
    """One thing init's apply phase would change: where (``DSQL``, or the target's place), what, the
    names it changes (the triggers it drops, the tables it records), and whether only --verbose
    shows it. The digest is of (where, what, names)."""

    where: str
    what: str
    names: tuple[str, ...] = ()
    verbose: bool = False

    def as_json(self) -> dict[str, Any]:
        return {"where": self.where, "what": self.what, "names": list(self.names), "verbose": self.verbose}

    @classmethod
    def from_json(cls, document: Mapping[str, Any]) -> "Change":
        return cls(str(document["where"]), str(document["what"]), tuple(str(n) for n in document.get("names") or ()),
                   bool(document.get("verbose", False)))


def changes_digest(changes: Sequence[Change]) -> str:
    """The first 16 hex digits of the SHA-256 of the sorted JSON of (where, what, names): equal
    digests mean the same changes, the triggers named included (S33)."""
    rows = sorted([change.where, change.what, list(change.names)] for change in changes)
    text = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def change_lines(changes: Sequence[Change], *, verbose: bool = False, width: int = 76) -> list[str]:
    """The would-change list as the screens show it, in the apply order (DSQL first): ``in DSQL``
    or ``on <the target's place>``, then each change, its names below it (the first five without
    --verbose)."""
    lines: list[str] = []
    where: Optional[str] = None
    for change in changes:
        if change.verbose and not verbose:
            continue
        if change.where != where:
            where = change.where
            lines += prose_lines("in DSQL" if where == IN_DSQL else f"on {where}", indent=2, hang=4, width=width)
        lines += prose_lines(change.what + (":" if change.names else ""), indent=4, hang=4, width=width)
        if change.names:
            names = list(change.names) if verbose else list(change.names[:NAMES_SHOWN])
            text = ", ".join(names)
            if len(change.names) > len(names):
                text += f" and {len(change.names) - len(names)} more (--verbose lists them)"
            lines += prose_lines(text, indent=6, hang=6, width=width)
    return lines


def would_change_section(changes: Sequence[Change], *, verbose: bool = False,
                         width: int = 76) -> tuple[str, list[str]]:
    """``init would change:`` and its lines (``  nothing`` when the list is empty; when only
    --verbose shows its changes, a line that says so: init still writes its records)."""
    lines = change_lines(changes, verbose=verbose, width=width)
    if lines:
        return WOULD_CHANGE, lines
    return WOULD_CHANGE, ["  init's own records only (--verbose lists them)"] if changes else ["  nothing"]


# A preview's rows (the 2026-12-18 redesign, G06): ``  <kind>  <exact name>``, the text at column 19.
CHANGE_COLUMN = 19
_CANARY_BOTH = re.compile(r"^create the schema (?P<schema>\S+) and its canary table (?P<table>\S+)$")
_CANARY_TABLE = re.compile(r"^create the canary table (?P<table>\S+)$")
_META_CREATE = re.compile(r"^create " + re.escape(META_SCHEMA) + r" \(schema version (?P<version>\d+)\)$")
_META_MIGRATE = re.compile(re.escape(MIGRATE_PREFIX) + r"(?P<old>\d+) to (?P<new>\d+)\b")
_GRANT = re.compile(r"^grant (?P<user>\S+) DML on (?P<on>\S+)$")
_TRIGGER_DROP = re.compile(r"^save and drop \d+ MySQL triggers?\b")
# init's records, as the ``records`` row names them (``record the stream identity``).
_RECORD_WORDS = {"record the stream identity": "the stream identity", "record that init passed": "that init passed",
            "record the target's identity": "the target's identity"}


def target_names(target: Any) -> list[str]:
    """How a preview's line 1 names the target, longest first: ``the clone dfr-handson-fallback``,
    ``the database reporting-db`` (target.existing), else ``the target <host>``, then its first
    part, then ``the target`` (G06-start-existing-preview; an RDS endpoint name is long)."""
    if getattr(target, "clone_of", None) is not None:
        return [f"the clone {target.host_label}", "the clone"]
    if getattr(target, "existing", None) is not None:
        return [f"the database {target.existing}", "the database"]
    host = str(getattr(target, "host", "") or "")
    label = host.split(".", 1)[0]
    return [*([f"the target {host}"] if host else []), *([f"the target {label}"] if label != host else []),
            "the target"]


def target_name(target: Any, template: str = "{}", *, width: int = 76) -> str:
    """The longest of ``target_names`` with which ``template`` (``would prepare {} for replication
    (one way):``) fits ``width`` cells; the last one when none does."""
    names = target_names(target)
    for name in names:
        if cells(template.format(name)) <= width:
            return name
    return names[-1]


def _change_field(change: Any, key: str) -> Any:
    return change.get(key) if isinstance(change, Mapping) else getattr(change, key, None)


def change_rows(changes: Sequence[Any], target: Any, *, verbose: bool = False) -> list[tuple[str, str]]:
    """init's would-change list as a preview's rows (G06): ``new schema  dfr in DSQL, with the table
    dfr._dfr_canary``, ``new database  _dfr_meta on the clone`` (``new schema`` on PostgreSQL),
    ``updated  _dfr_meta to schema 3 (older builds cannot read it)``, one ``dropped trigger`` row
    per trigger (and one ``saved`` row for several). ``verbose`` (the record, --verbose, dfr check
    --verbose): the schema version, the update's from-version and the ``records`` row of what init
    records in _dfr_meta. ``changes``: ``Change`` or its document; the list and its digest are
    unchanged (--json keeps them)."""
    noun = target.noun() if hasattr(target, "noun") else "the target"
    existing = getattr(target, "existing", None) is not None
    meta_kind = "new schema" if getattr(target, "engine", "") == "aurora-postgresql" else "new database"
    rows: list[tuple[str, str]] = []
    records: list[str] = []
    at: Optional[int] = None                    # where the records row goes: the first record's place
    for change in changes:
        what = str(_change_field(change, "what") or "")
        names = [str(name) for name in _change_field(change, "names") or ()]
        if found := _CANARY_BOTH.match(what):
            rows.append(("new schema", f"{found['schema']} in DSQL, with the table {found['table']}"))
        elif found := _CANARY_TABLE.match(what):
            rows.append(("new table", f"{found['table']} in DSQL"))
        elif found := _META_CREATE.match(what):
            rows.append((meta_kind, f"{META_SCHEMA} on {noun}"
                         + (f" (schema version {found['version']})" if verbose else "")))
        elif found := _META_MIGRATE.match(what):
            moved = f"from schema {found['old']} to {found['new']}" if verbose else f"to schema {found['new']}"
            rows.append(("updated", f"{META_SCHEMA} {moved} (older builds cannot read it)"))
        elif found := _GRANT.match(what):
            rows.append(("granted", f"{found['user']} DML on {found['on']}"))
        elif _TRIGGER_DROP.match(what):
            restores = "a rollback or the teardown restores" if existing else "a rollback restores"
            if len(names) == 1:
                rows.append(("dropped trigger", f"{names[0]} ({restores} it)"))
            else:
                rows += [("dropped trigger", name) for name in names]
                rows.append(("saved", f"the {count(len(names), 'trigger')}' definitions ({restores} them)"))
        elif what in _RECORD_WORDS or what.startswith("record that the target is "):
            if verbose:
                at = len(rows) if at is None else at
                records.append(_RECORD_WORDS.get(what) or what.removeprefix("record ").split(" (target.existing)")[0])
        elif _change_field(change, "verbose"):
            continue                            # init's own bookkeeping (the catalogs, the excluded tables)
        elif what.startswith(("record the tables excluded", "clear the record of the tables")):
            continue
        else:
            rows.append(("change", what + (f": {', '.join(names)}" if names else "")))
    if records:
        said = records[0] if len(records) == 1 else ", ".join(records[:-1]) + " and " + records[-1]
        rows.insert(at if at is not None else len(rows), ("records", f"{said}, in {META_SCHEMA}"))
    return rows


def change_row_lines(rows: Sequence[tuple[str, str]], *, width: int = 76) -> list[str]:
    """``change_rows`` laid out, the text at ``CHANGE_COLUMN``."""
    from .output import labelled_rows

    return labelled_rows(rows, width=width, column=CHANGE_COLUMN)


def one_way_changes(changes: Sequence[Any]) -> bool:
    """init's list holds a change a start asks before (G06): a schema, _dfr_meta, a trigger or a
    grant, anything but its records."""
    for change in changes:
        what = str(_change_field(change, "what") or "")
        if _change_field(change, "verbose") or what in _RECORD_WORDS or what.startswith(
                ("record ", "clear the record of the tables")):
            continue
        return True
    return False


# The apply order (S14): each write of the check phase waits in it until the apply phase.
_CANARY, _META, _GRANTS, _RECORDS, _CHECKS, _TRIGGERS, _OUTCOME = range(7)


@dataclass
class _Write:
    """A step of the apply phase, found by the check phase: it adds its items (its ok item, or the
    failure that stops the phase) where the check phase would have put them (``slot``)."""

    rank: int
    label: str
    apply: Callable[[], None]
    changes: tuple[Change, ...] = ()
    written: Optional[str] = None               # "written before it stopped:"'s line; None: a check
    slot: Optional[int] = None
    target: bool = True                         # a write on the target (False: DSQL's canary)


@dataclass
class _Phases:
    """What the check phase found for the apply phase. ``phase``: ``check`` (nothing is written)
    or ``all``. With no ``_Phases`` (a helper called on its own) each write is made at once."""

    phase: Literal["check", "all"] = "all"
    counts: bool = True                         # count the rows of the declared baseline
    counted: Optional[Mapping[str, Any]] = None     # counts=False: the counts the check phase showed
    writes: list[_Write] = field(default_factory=list)
    meta_version: int = 0                       # _dfr_meta's schema version as found (0: none)
    meta_ready: bool = False                    # _dfr_meta at this build's version: readable whole
    meta_later: bool = False                    # the account on _dfr_meta: checked by the apply phase
    plan_later: bool = False                    # the start judgement: made by the apply phase
    blocked: bool = False                       # a check blocks the apply phase
    applied: list[str] = field(default_factory=list)
    stopped: Optional[str] = None               # the label of the step that stopped the apply phase
    withdrawn: bool = False

    @property
    def ordered(self) -> list[_Write]:
        return sorted(self.writes, key=lambda write: write.rank)

    @property
    def changes(self) -> list[Change]:
        return [change for write in self.ordered for change in write.changes]


def _later(phases: Optional[_Phases], checks: Checklist, rank: int, label: str, apply: Callable[[], None], *,
           changes: Sequence[Change] = (), written: Optional[str] = None, target: bool = True) -> None:
    """A write: made at once without ``phases`` (a helper called on its own); otherwise a step of
    the apply phase, with its change in the would-change list."""
    if phases is None:
        apply()
        return
    phases.writes.append(_Write(rank, label, apply, tuple(changes), written, len(checks.items), target))


@dataclass
class _Pending:
    """Changes to the target made only when every check passed."""

    drop_triggers: list[triggers.MappedTrigger] = field(default_factory=list)
    target_schemas: set[str] = field(default_factory=set)
    meta_grants_shown: bool = False             # the _dfr_meta GRANTs failed and their statements were printed
    lock_wait: Optional[int] = None             # target.existing: each DROP TRIGGER waits at most this long (NC-39)


@dataclass
class _Seen:
    """What init found about replication on the target: the closing next: line follows it."""

    state: Optional[lease.LeaseState] = None
    started: bool = False                       # a shard has been consumed (or a reset noted one had)
    first: bool = False                         # no init has passed on this _dfr_meta yet
    record: Optional[init_record.InitRecord] = None      # INIT_KEY as init found it

    @property
    def frozen(self) -> bool:
        return self.state is not None and self.state.frozen_at is not None

    @property
    def running(self) -> bool:
        return self.state is not None and self.state.held


@dataclass
class _Found:
    """What the facts and the JSON say besides the items."""

    cfg: ReplicatorConfig                       # as checked (source.cdc_stream_id filled)
    configured: Optional[ReplicatorConfig] = None   # as configured: what the digests are of
    kinesis: Optional[KinesisStreamInfo] = None
    cdc: Optional[CdcStreamInfo] = None
    dsql: Optional[str] = None                  # the DSQL connection's description
    target: Optional[str] = None                # the target connection's description
    writer: Optional[str] = None                # the target's writer instance (Aurora)
    made_by_clone: bool = False
    counts: Optional[dict[str, int]] = None
    baseline: dict[str, Any] = field(default_factory=dict)
    plan: Optional[StartupPlan] = None
    reads_from: Optional[str] = None            # before _dfr_meta: where a fresh start reads (re-test Q-42)
    loaded: Any = None                          # config.layers.LoadedConfig of this configuration
    catalog_read: bool = False                  # the DSQL catalog was read (once)
    phases: Optional[_Phases] = None            # None: each write at once (a helper called on its own)
    host: str = ""                              # the target as the would-change list names it (TargetConfig.place)
    withdraw: Optional[Callable[[], bool]] = None   # an apply phase that stopped: the failed outcome
    opened: bool = True                         # the target opened (False: its own checks did not run, F7)
    first_init: bool = False                    # no init has passed on this _dfr_meta yet (target.existing's checks)
    fk_children: list[str] = field(default_factory=list)    # target.existing: tables outside with foreign keys in


class _Steps:
    """Runs target checks one by one: a driver error becomes the step's own failed item and the
    next step goes on (F39). A lost connection ends them all: it is reported once."""

    def __init__(self, db: TargetDb, checks: Checklist, again: Command) -> None:
        self.db, self.checks, self.again = db, checks, again

    def run(self, label: str, step: Callable[..., T], *args: Any, **kwargs: Any) -> tuple[bool, Optional[T]]:
        try:
            return True, step(*args, **kwargs)
        except (psycopg.Error, mysql.connector.Error) as exc:
            if is_connection_loss(exc):
                raise
            _rollback(self.db)
            database_error(self.checks, label, exc, self.again)
            return False, None


def database_error(checks: Checklist, label: str, exc: BaseException, again: Command) -> None:
    denied = denied_privilege(exc)
    if denied:
        # Named, as the driver names it: "the privileges in the runbook" was a search.
        checks.add("fail", label, f"the init account lacks a privilege: {denied}",
                   "grant it (these are the grants), then check again", commands=(dfr("setup", "sql"), again))
    else:
        checks.add("fail", label, f"database error: {str(exc).strip()[:300]}",
                   "check the target's connection and its error log, then check again", commands=(again,))


def _rollback(db: Optional[TargetDb]) -> None:
    if db is None:
        return
    try:
        db.rollback()
    except Exception:  # noqa: BLE001 - the step's error is what is reported
        pass


def _say(progress: Optional[TextIO], text: str) -> None:
    """A progress line on a terminal (stderr): the screen itself comes at the end."""
    if progress is not None:
        progress.write(text + "\n")
        progress.flush()


def run_init(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO, color: bool = False,
             options: InitOptions = InitOptions(), verbose: bool = False, as_json: bool = False,
             progress: Optional[TextIO] = None, gate: Gate = GO, expect: Optional[str] = None,
             again: str = "init") -> int:
    """Run init and print its screen (``--json``: the document), as ``gate`` says (S3, §7.1).

    ``go`` (``--yes``, and every in-process caller): both phases at once, the apply phase refused
    when ``expect`` (start's preview's digest, S33) is given and differs. ``ask`` (a terminal): the
    check phase, what init would change and the question; after the word, the apply phase of
    exactly what was shown (the digest; the row counts are not counted twice). ``preview`` (no
    terminal, no --yes), and ``ask`` with ``--json`` (a document is read by a program): the check
    phase and the confirmed command; nothing written, exit 2 (S5). A check phase that blocks asks
    nothing and exits as it does. ``again``: the command the remedies name (init, or start for
    start's child). ``progress``: where the progress goes; by default stderr when it is a terminal
    (never with ``--json``), as one live line there (``live.progress_stream``)."""
    if progress is None and not as_json:
        progress = live.progress_stream(sys.stderr, color=color)
    try:
        return _run_init(cfg, services, config_label=config_label, out=out, color=color, options=options,
                         verbose=verbose, as_json=as_json, progress=progress, gate=gate, expect=expect, again=again)
    finally:
        live.done(progress)                     # a live line never outlives the command (STYLE rule 7)


def _run_init(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO, color: bool,
              options: InitOptions, verbose: bool, as_json: bool, progress: Optional[TextIO], gate: Gate,
              expect: Optional[str], again: str) -> int:
    if again == "start":
        options = replace(options, again="start")
    if gate.mode == "go":
        report = init_report(cfg, services, config_label=config_label, options=options, progress=progress,
                             expect=expect)
        live.done(progress)
        _print_report(out, report, as_json=as_json, verbose=verbose, color=color)
        return report.exit_code
    if gate.out is None:
        gate = replace(gate, out=out)               # the preview and the question go where the screen goes
    # On a database that exists now a terminal asks for its name whatever the flags (NC-35).
    asked = replace(options, ask_migration_complete=None,
                    migration_at_question=bool(cfg.target.existing) or not options.forward_cdc_stopped)
    check = init_report(cfg, services, config_label=config_label, options=asked, progress=progress, phase="check")
    live.done(progress)                         # the verdict is the first line left (CRIT-09)
    if check.data.get("blocked"):
        # init was asked to run: its checks failed, nothing was written.
        failed = replace(check, verdict=check.verdict_line.replace("init would fail", "init failed", 1)
                         .replace("init would not run", "init cannot run", 1))
        _print_report(out, failed, as_json=as_json, verbose=verbose, color=color)
        return check.exit_code
    preview, ask = init_preview(cfg, check, options, config_label=config_label, verbose=verbose,
                                state_dir=getattr(services, "state_dir", None))
    if as_json:
        flagged = tuple(replace(command, confirmed=True) for command in ask.with_flag)
        document = replace(preview, verdict=f"{prompt.DRY_RUN}; {preview.verdict_line}", next=flagged,
                           next_note=prompt.confirmed_note(ask), exit_code=PREVIEWED_EXIT,
                           data={**preview.data, "previewed": True})
        _print_report(out, document, as_json=True)
        return PREVIEWED_EXIT
    if gate.mode == "ask":
        # The result after the word shows the notes with their commands: the preview above the
        # question leaves them out, so a terminal shows each once (the 2026-12-07 output review,
        # finding F3). A preview without a terminal is the only screen and keeps them.
        preview = replace(preview, checks=[replace(c, verbose=True) if c.state == "info" else c
                                           for c in preview.checks])
    outcome = through(gate, preview, ask, verbose=verbose, color=color)
    if outcome == "previewed":
        return PREVIEWED_EXIT
    if outcome == "declined":
        return int(ExitCode.OK)
    confirmed = options
    if check.data.get("migration_needed"):
        confirmed = replace(options, ask_migration_complete=_confirmed_at_question)
    # After the word, one step (F8): the check phase's lines are not said again.
    _say(progress, "applying the changes…")
    report = init_report(cfg, services, config_label=config_label, options=confirmed, progress=None,
                         expect=str(check.data.get("digest")), counts=False, counted=check.data.get("baseline"))
    live.done(progress)
    _print_report(out, report, as_json=False, verbose=verbose, color=color)
    return report.exit_code


# init's previewed exit (S5): it acted without a question before this change.
PREVIEWED_EXIT = 2


def _confirmed_at_question(target: str) -> bool:
    """The migration, confirmed by the word typed at init's question (it named the target)."""
    del target
    return True


def _print_report(out: TextIO, report: Report, *, as_json: bool, verbose: bool = False, color: bool = False) -> None:
    if as_json:
        out.write(json.dumps(render_json(report), default=str, indent=2) + "\n")
        return
    from .. import activity
    from .check_cmd import not_yet_labelled

    report = replace(report, checks=not_yet_labelled(report, report.checks))
    full = report
    if report.sections[:1] and report.sections[0][0] == WOULD_CHANGE:
        changes = [Change.from_json(c) for c in report.data.get("would_change") or ()]
        full = replace(report, sections=[would_change_section(changes, verbose=True), *report.sections[1:]])
    # The screen and, in the record, the full rendering (decision 1 of the 2026-12-18 redesign).
    activity.said(report.screen_line)
    screen = render_text(full if verbose else report, verbose=verbose, color=color)
    kept = None if verbose else render_text(full, verbose=True) + "\n"
    activity.show(out, screen + "\n", full=kept)


def migration_lines(target: str, *, width: int = 76) -> list[str]:
    """What the first init's question is about (P1's migration preview, at 76 columns)."""
    return [*prose_lines(f"Has the migration from Aurora to DSQL finished? The target is {target}.", indent=0,
                         hang=0, width=width),
            "  - the application no longer writes to the original Aurora cluster",
            "  - the migration's replication into DSQL (a DMS task or an MSK Connect",
            "    connector) applied its last change and is stopped"]


def existing_lines(cfg: ReplicatorConfig, data: Mapping[str, Any], *, width: int = 76) -> list[str]:
    """What the first changes on a database that exists now are about (target.existing, NC-35):
    the target named, the migration, the writers, _dfr_meta and the triggers, the foreign keys of
    tables outside the replication (NC-60) and, in snapshot mode, the first load."""
    existing = cfg.target.existing
    triggers = [name for change in data.get("would_change") or () if str(change.get("what", "")).startswith(
        "save and drop ") for name in change.get("names") or ()]
    bullets = [f"- the migration into DSQL is finished, and nothing replicates from {existing} into DSQL",
               "- nothing but the replicator writes to the replicated tables on it"]
    if cfg.target.engine == "aurora-postgresql":
        bullets.append("- init creates the schema _dfr_meta on it")
    elif triggers:
        bullets.append(f"- init creates _dfr_meta on it, and saves and drops {len(triggers)} "
                       f"{'trigger' if len(triggers) == 1 else 'triggers'} ({listed(triggers, NAMES_SHOWN)})")
    else:
        bullets.append("- init creates _dfr_meta on it")
    children = [str(name) for name in data.get("fk_children") or ()]
    if children:
        bullets.append(f"- while replicating, foreign keys are not checked: rows of {len(children)} "
                       f"{'table' if len(children) == 1 else 'tables'} outside the replication "
                       f"({listed(children, NAMES_SHOWN)}) that reference replicated rows are not deleted with them")
    if cfg.baseline.mode == "snapshot":
        bullets.append("- the first load (dfr admin resync --all) replaces each table's rows with DSQL's: rows that "
                       "DSQL lacks are deleted")
    lines = prose_lines(f"The target is {existing}, a database that exists now (target.existing).", indent=0,
                        hang=0, width=width)
    for bullet in bullets:
        lines += prose_lines(bullet, indent=2, hang=4, width=width)
    return lines


def init_preview(cfg: ReplicatorConfig, check: Report, options: InitOptions, *, config_label: str,
                 verbose: bool = False, state_dir: Any = None) -> tuple[Report, Ask]:
    """The preview of ``dfr init`` (§7.1) from its check phase's report, and its question: the
    would-change list, the migration's bullets before the first start, a drop of this target's
    state first (S12); without a terminal, ``next:`` is init with --yes, confirmed."""
    changes = [Change.from_json(c) for c in check.data.get("would_change") or ()]
    sections = [would_change_section(changes, verbose=verbose)]
    flags = list(options.as_args())
    existing = cfg.target.existing
    if check.data.get("migration_needed") and existing:
        # The database's identifier is the word (NC-35): typed, it confirms the migration too.
        sections.append(("", existing_lines(cfg, check.data)))
        if CONFIRM not in flags:
            flags.insert(0, CONFIRM)
        if CONFIRM_TARGET not in flags:
            flags[1:1] = [CONFIRM_TARGET, existing]
        ask = Ask(existing, f"Type {existing} to make the changes above, or press Enter to stop",
                  (dfr("init", *flags, "--yes"),))
        verdict = check.verdict_line
        dropped = _drop_line(cfg, config_label, check.data, state_dir)
        if dropped:
            verdict = f"{dropped}\n{verdict}"
        return replace(check, sections=sections, verdict=verdict), ask
    if check.data.get("migration_needed"):
        sections.append(("", migration_lines(cfg.target.place(region=True))))
        question = "Type yes to confirm the migration has finished and make the changes above, or press Enter to stop"
        if CONFIRM not in flags:
            flags.insert(0, CONFIRM)
    else:
        # The list above is what the word lets init do (F18: "record it" named nothing on the screen).
        question = "Type yes to make the changes above, or press Enter to stop"
    verdict = check.verdict_line
    dropped = _drop_line(cfg, config_label, check.data, state_dir)
    if dropped:
        verdict = f"{dropped}\n{verdict}"
    ask = Ask("yes", question, (dfr("init", *flags, "--yes"),))
    return replace(check, sections=sections, verdict=verdict), ask


def _drop_line(cfg: ReplicatorConfig, config_label: str, data: Mapping[str, Any], state_dir: Any) -> Optional[str]:
    """The preview's first line after a drop of this target's replication state that no init has
    passed since (S12)."""
    from .. import host_state, sentinel

    try:
        marker = host_state.read_drop_marker(state_dir or sentinel.state_dir(), host=cfg.target.host,
                                             port=cfg.target.effective_port, database=cfg.target.database,
                                             config_path=config_label)
    except Exception:  # noqa: BLE001 - a line of the preview only; start and status say why it is unreadable
        return None
    if marker is None:
        return None
    passed = data.get("init_passed_at")
    try:
        if passed and datetime.fromisoformat(str(passed)) > marker.dropped_at:
            return None
    except (TypeError, ValueError):
        pass
    return f"the replication state of this target was dropped at {_utc(marker.dropped_at)}: init prepares it " \
           "from scratch"


def init_report(cfg: ReplicatorConfig, services: Services, *, config_label: str,
                options: InitOptions = InitOptions(), progress: Optional[TextIO] = None,
                phase: Literal["check", "all"] = "all", expect: Optional[str] = None, counts: bool = True,
                counted: Optional[Mapping[str, Any]] = None, seen: Optional[dict[str, Any]] = None) -> Report:
    """Every check, the start judgement at the end, and what to do next, as a report (S14).

    ``seen``: a dict the caller reads after (dfr check): ``kinesis``, the stream's summary init
    read (its creation and retention give the first start's deadline before init, G06).

    ``phase``: ``check`` runs the checks and writes nothing (``dfr check``, init's preview); its
    report has the section ``init would change:`` and ``data["would_change"]`` and ``digest``.
    ``all`` runs the check phase, then, when no check blocks and ``expect`` is None or the digest
    of the list (else ``changed_since_shown``, exit 2), the apply phase. ``counts`` False: the row
    counts are not counted (start's check child, a prepared target, init after its question);
    ``counted``: the baseline the check phase reported, which the apply phase records then."""
    if phase not in ("check", "all"):
        raise ValueError(f"init's phase is check or all, not {phase!r}")
    from .check_cmd import _before_access, _no_clone_report

    def waiting(missing: host_state.NotYet) -> Report:
        report = _no_clone_report(cfg, config_label, missing)
        verdict = missing.would_not("init") if phase == "check" else missing.cannot_run("init")
        return replace(report, command="init", subject=None, data={**report.data, "blocked": True},
                       verdict=verdict)

    missing = host_state.before_clone(cfg, config_label, aws=getattr(services, "aws", None),
                                      state_dir=getattr(services, "state_dir", None))
    if missing is not None:
        # As dfr check (S15): no clone, no target to check. The 2026-12-07 hands-on test ran init
        # after the preparation, and its target item said the instance profile could not read the
        # secret, when only the clone was missing. Before the AWS preparation, its step (NS1). Not
        # yet, not a failure (STYLE rule 1): the ✗ and exit 1 stay.
        return waiting(missing)
    phases = _Phases(phase=phase, counts=counts, counted=counted)
    configured = cfg                         # the digests are of the configuration as configured
    checks = Checklist()
    found = _Found(cfg, configured=cfg, phases=phases, host=cfg.target.place())
    found.loaded = _loaded(cfg)
    provisional = options.check_options(started=False)      # the started form is set once it is known
    _configuration(cfg, found.loaded, checks, provisional)

    _say(progress, "checking AWS…")
    kinesis, cdc = _check_aws(cfg, services, checks, options)
    found.kinesis, found.cdc = kinesis, cdc
    if seen is not None:
        seen["kinesis"] = kinesis
    if cdc is not None and cfg.source.cdc_stream_id is None:
        cfg = cfg.with_cdc_stream(cdc.stream_id)            # found by its Kinesis stream; recorded below
    found.cfg = cfg
    _say(progress, "checking DSQL…")
    dsql = _check_dsql(cfg, services, checks, provisional, phases=phases)
    found.dsql = dsql.description if dsql is not None else None

    db: Optional[TargetDb] = None
    try:
        db = services.open_target(cfg, admin=True)
        # The connection only: the clone and its original are the first init's identity item's and
        # the target fact's (re-test Q-45).
        # "connected as <user> (writer) to" and the endpoint (G06-check-before-init-verbose): the
        # long name last, alone on its line when it does not fit.
        where, _, user = db.description.rpartition(" as ")
        checks.add("ok", "target", f"connected as {user} (writer) to {where}" if where
                   else f"connected to {db.description} (writer)")
        found.target = db.description
    except ReplicatorError as err:
        # A database that exists now, its access not granted yet (batch F, NC-31): as before the
        # clone, the access script is the step (before the AWS preparation, the preparation).
        access = _before_access(cfg, config_label, services, err)
        if access is not None:
            if dsql is not None:
                dsql.close()
            return waiting(access)
        found.opened = False
        if isinstance(err, TargetUnavailable):
            _unreachable_item(cfg, err, checks, options)
        else:
            checks.add_error("target", err)
            _iam_hint(cfg, cfg.target.admin_credentials or cfg.target.credentials, "target", checks)
    init_checks.endpoint(cfg.target.host, checks, cfg.target.platform)

    init_checks.tls(cfg, checks, provisional)

    pending = _Pending()
    seen = _Seen()
    changed = False
    try:
        if db is not None:
            try:
                _on_target(cfg, configured, services, db, dsql, checks, options, pending, seen, found, progress)
            except (psycopg.Error, mysql.connector.Error) as exc:
                _rollback(db)
                database_error(checks, "_dfr_meta", exc, provisional.again())
        if dsql is not None and not found.catalog_read:
            _collect_dsql(cfg, dsql, checks, provisional)       # reported, although the target cannot use it
        phases.blocked = bool(_blocking(checks.failures, seen))
        if phase == "all" and not phases.blocked:
            if expect is not None and changes_digest(phases.changes) != expect:
                changed = True
            else:
                _apply(checks, seen, found, options, db)
    finally:
        if db is not None:
            db.close()
        if dsql is not None:
            dsql.close()
    _notices(cfg, checks)                   # last, as status shows it (X5): the first items are what blocks
    if changed:
        return _changed_report(config_label, checks, seen, found, options, expect)
    return _report(config_label, checks, seen, found, options)


def _unreachable_item(cfg: ReplicatorConfig, err: TargetUnavailable, checks: Checklist, options: Any) -> None:
    """The target item of a target that cannot be reached. F9: before the replicator's first start
    there is no replicator to retry; the network is what to check."""
    again = dfr(*options.rerun())
    detail = redact(unreachable_text(err) + (f"\n{err.why}" if err.why else ""))
    if getattr(err, "origin", None) is not None and err.action:
        # Secrets Manager or this host's AWS credentials, not the target (R3-1/R5-A): their note.
        note = err.action if ran_before() else err.action.removesuffix(f"; {RUN_RETRIES}")
    else:
        note = reach_note("run init again", cfg=cfg) if not ran_before() else RETRIES
    checks.items.append(Check("fail", "target", detail, note, (again,), "target_unreachable", kind=err.kind))


def _blocking(failures: Sequence[Check], seen: _Seen) -> list[Check]:
    """The failures that keep the apply phase from running. On a frozen target only the state
    store's and the binlog's matter (the rest is about replicating from DSQL); after the start, a
    DSQL out of reach does not (D28: an upgrade that migrates ``_dfr_meta`` must not need DSQL)."""
    if seen.frozen:
        return [f for f in failures if f.label in _FROZEN_ITEMS]
    if seen.started:
        return [f for f in failures if not _out_of_reach(f)]
    return list(failures)


def _apply(checks: Checklist, seen: _Seen, found: _Found, options: InitOptions, db: Optional[TargetDb]) -> None:
    """The apply phase (S14): the writes the check phase found, in the apply order, each adding its
    items where the check phase would have put them. The first that fails stops it: what was
    written before is kept in ``applied``, and an earlier pass is withdrawn once ``_dfr_meta`` was
    written to (the outcome a failed init records)."""
    phases = found.phases
    assert phases is not None
    again = options.check_options(started=seen.started).again()
    placed: list[tuple[Optional[int], int, list[Check]]] = []
    for number, write in enumerate(phases.ordered):
        before = len(checks.items)
        lost = False
        try:
            write.apply()
        except (psycopg.Error, mysql.connector.Error) as exc:
            # A lost connection stops it too: what was written before is said, nothing more is tried.
            lost = is_connection_loss(exc)
            if not lost:
                _rollback(db if write.target else None)
            database_error(checks, write.label, exc, again)
        except ReplicatorError as err:
            _rollback(db if write.target else None)
            checks.add_error(write.label, err)
        except KeyboardInterrupt:
            # A Ctrl-C or a hangup (main.Hangup) stops it as a failure does: the earlier pass goes too.
            if _META < write.rank < _OUTCOME and found.withdraw is not None:
                _rollback(db)
                try:
                    found.withdraw()
                except Exception:  # noqa: BLE001 - the connection it cut into; the stop is what is said
                    _rollback(db)
            raise
        added = checks.items[before:]
        del checks.items[before:]
        placed.append((write.slot, number, added))
        if any(item.state == "fail" for item in added):
            phases.stopped = write.label
            if _META < write.rank < _OUTCOME and found.withdraw is not None and not lost:
                try:
                    phases.withdrawn = found.withdraw()
                except (psycopg.Error, mysql.connector.Error):
                    # Not withdrawn (a lost connection too): the report says what was written, and
                    # claims no withdrawal; the step's own error is the item shown.
                    _rollback(db)
            break
        if write.written:
            phases.applied.append(write.written)
    end: list[Check] = []
    for slot, _, items in sorted(placed, key=lambda row: (-1 if row[0] is None else row[0], row[1]), reverse=True):
        if slot is None:
            end[:0] = items
        else:
            checks.items[slot:slot] = items
    checks.items.extend(end)


def _on_target(cfg: ReplicatorConfig, configured: ReplicatorConfig, services: Services, db: TargetDb,
               dsql: Optional[TargetDb], checks: Checklist, options: InitOptions, pending: _Pending, seen: _Seen,
               found: _Found, progress: Optional[TextIO]) -> None:
    """The checks that need the target, each on its own (``_Steps``); the writes they find wait for
    the apply phase (``found.phases``): the state store, the GRANTs, the records, the start
    judgement when ``_dfr_meta`` is not readable yet, the trigger drop and the outcome."""
    phases = found.phases
    assert phases is not None
    host = found.host
    provisional = options.check_options(started=False)
    steps = _Steps(db, checks, provisional.again())
    _, facts = steps.run("target server", read_server, db)
    if facts is not None:
        init_checks.server(cfg, facts, checks, provisional)
    admin_user = _admin_user(cfg, found.loaded)
    run_user, run_connected = _check_run_account(cfg, services, checks, provisional, admin_user=admin_user)
    done, stored = steps.run("_dfr_meta", _check_state_store, db, checks, provisional, phases=phases, host=host)
    if not done or stored is None or not stored[0]:
        return
    seen.state = stored[1]
    exists = phases.meta_version > 0
    steps.run("account", _grant_meta, db, run_user, checks, provisional, phases=phases, host=host)
    started = False
    reset: Optional[datetime] = None
    record: Optional[init_record.InitRecord] = None
    if exists:
        started = init_record.replication_started(db)
        reset = init_record.reset_at(db) if not started else None
        record = init_record.read(db)
        db.rollback()
    seen.started, seen.record = started, record
    seen.first = record is None
    found.first_init = seen.first
    if cfg.target.existing and seen.first:
        _existing_init_later(cfg, services, phases, checks)
    opts = options.check_options(started=started)
    steps.again = opts.again()
    if not started:
        _check_migration(cfg, checks, options)              # asked before the catalogs and the row counts
    steps.run("stream ids", _check_identity, cfg, db, found.kinesis, checks, opts, phases=phases, host=host,
              exists=exists)
    _, server = steps.run("target", target_identity.read_server, db)
    recorded = target_identity.load(db) if exists else None
    db.rollback()
    if server is not None:
        found.writer = server.instance
        if seen.first:
            _first_init_target(cfg, server, found, checks)
    _say(progress, "reading the catalogs…")
    found.catalog_read = True
    fresh = _collect_dsql(cfg, dsql, checks, opts) if dsql is not None else None
    steps.run("mapping", _check_mapping, cfg, services, db, dsql, fresh, found.cdc, checks, options, opts, facts,
              pending, first=not started, frozen=seen.frozen, running=seen.running, progress=progress, found=found,
              steps=steps)
    if not seen.frozen and run_connected:
        if phases.meta_ready and not phases.meta_later:
            _start_judgement(cfg, configured, services, db, checks, seen, found)
        else:
            # _dfr_meta is created, migrated or granted first: the start judgement reads it as the
            # replicator does (the apply phase). Before it exists no checkpoint or reset can, so
            # where a fresh start reads is the configuration's (re-test Q-42). Not with an older or
            # ungranted _dfr_meta: replication may have started there, and the fact would be false.
            phases.plan_later = True
            if not exists:
                found.reads_from = first_reads_from(cfg)
            _later(phases, checks, _CHECKS, "start",
                   lambda: _start_judgement(cfg, configured, services, db, checks, seen, found))
    if pending.drop_triggers:
        _triggers_later(db, pending, checks, opts, seen, found, exists=exists)

    passing = not _deciding(checks)

    def outcome() -> None:
        passed = not checks.failures
        if cfg.target.existing:
            # The mode record (NC-63): teardown, drop and rollback read it; committed with the outcome.
            init_record.record_target_mode(db, existing=cfg.target.existing, host=cfg.target.host)
        init_record.record_outcome(db, passed=passed, started=started, reset=reset, cfg=configured,
                                   build=version.build_id())
        if passed and recorded is None and server is not None:
            target_identity.save(db, configured, server)    # the first init that passes, or an upgraded host

    def withdraw() -> bool:
        """The outcome of an apply phase that stopped; whether an earlier pass went with it."""
        init_record.record_outcome(db, passed=False, started=started, reset=reset, cfg=configured,
                                   build=version.build_id())
        if record is None or started:
            return False
        after = init_record.read(db)
        db.rollback()
        return after is None

    changes = []
    if cfg.target.existing:
        changes.append(Change(host, f"record that the target is {cfg.target.existing} (target.existing)",
                              verbose=True))
    if passing:
        changes.append(Change(host, "record that init passed", verbose=True))
        if recorded is None and server is not None:
            changes.append(Change(host, "record the target's identity", verbose=True))
    _later(phases, checks, _OUTCOME, "init", outcome, changes=changes,
           written="recorded that init passed" if passing else "kept the init record")
    found.withdraw = withdraw


def _existing_init_later(cfg: ReplicatorConfig, services: Services, phases: Optional[_Phases],
                         checks: Checklist) -> None:
    """The first init on a database that exists now writes the state directory's
    ``existing-init-<stem>.json`` (this configuration's) before it changes the database (NC-50,
    NC-63): its target is locked until the teardown's host part."""
    def write() -> None:
        from .. import sentinel

        existing = cfg.target.existing
        assert existing is not None
        state_dir = getattr(services, "state_dir", None) or sentinel.state_dir()
        try:
            host_state.write_existing_init(state_dir, database=existing, host=cfg.target.host,
                                           port=cfg.target.effective_port, at=datetime.now(timezone.utc))
        except OSError as err:
            checks.add("fail", "state directory", f"cannot record that init runs on {existing} "
                       f"({host_state.existing_init_path(state_dir).name}): {err.strerror or err}",
                       "init runs as root or the service user (the wrapper runs it so); then run init again")

    _later(phases, checks, _CANARY, "state directory", write, target=False)


MIGRATION_NOT_CONFIRMED = "migration_not_confirmed"
OTHER_SETUP_EXISTING = "other_setup_existing"   # another deployment's _dfr_meta on target.existing (NC-61)


def _deciding(checks: Checklist) -> list[Check]:
    """The failures that change what the apply phase would do. Not the migration's confirmation:
    the question (init's or start's) gives it, and the list shown before it is what the confirmed
    init changes, so that start's check child and its init child agree on the digest (S33)."""
    return [item for item in checks.failures if item.code != MIGRATION_NOT_CONFIRMED]


def _start_judgement(cfg: ReplicatorConfig, configured: ReplicatorConfig, services: Services, db: TargetDb,
                     checks: Checklist, seen: _Seen, found: _Found) -> None:
    found.plan = _end_plan(cfg, configured, services, found.kinesis, checks)
    if found.plan is not None and found.plan.frozen:
        seen.state = lease.read_state(db)            # frozen while init ran
        db.rollback()


def _triggers_later(db: TargetDb, pending: _Pending, checks: Checklist, opts: init_checks.CheckOptions,
                    seen: _Seen, found: _Found, *, exists: bool = True) -> None:
    """The check phase's part of the trigger drop: on a frozen target (D95), or with failures, it
    says why they stay; otherwise the drop is the apply phase's last write but the outcome, and it
    reads the freeze again right before it (``_drop_triggers``)."""
    state = lease.read_state(db) if exists else None
    db.rollback()
    number = len(pending.drop_triggers)
    if state is not None and state.frozen_at is not None:
        seen.state = state
        checks.add("info", "triggers", f"replication is frozen: {_n(number, 'trigger')} on replicated tables "
                   f"{_be(number)} the application's and {_be(number, 'stays', 'stay')} in place")
        return
    if checks.failures:
        blocking = bool(_deciding(checks))
        why = "the failures above are fixed" if blocking else "the migration is confirmed"
        checks.add("info", "triggers", f"{_n(number, 'trigger')} will be saved and dropped once {why}")
        if blocking:
            return
    # schema.trigger, as the teardown and admin state drop name them (re-test P-27).
    names = tuple(t.name for t in pending.drop_triggers)
    word = "trigger" if number == 1 else "triggers"

    def drop() -> None:
        seen.state = _drop_triggers(db, pending, checks, opts)

    again = (f"teardown or a rollback creates {'it' if number == 1 else 'them'} again as "
             f"{'its definer' if number == 1 else 'their definers'}" if found.cfg.target.existing
             else f"a rollback creates {'it' if number == 1 else 'them'} again")
    _later(found.phases, checks, _TRIGGERS, "triggers", drop,
           changes=(Change(found.host, f"save and drop {number} MySQL {word} ({again})", names),),
           written=f"saved and dropped {number} MySQL {word}")


def _end_plan(cfg: ReplicatorConfig, configured: ReplicatorConfig, services: Services,
              kinesis: Optional[KinesisStreamInfo], checks: Checklist) -> Optional[StartupPlan]:
    """The replicator's start judgement, as its account and as if this init's record were written
    (FE1): its items join init's, without the ones init reported itself."""
    try:
        run_db = services.open_target(cfg)
    except ReplicatorError:
        return None                                 # the account item says why
    try:
        plan = startup_plan(cfg, services, run_db, kinesis=kinesis,
                            as_if_init=init_record.pending(configured, build=version.build_id()))
    except ReplicatorError as err:
        checks.add_error("start", err)
        return None
    except (psycopg.Error, mysql.connector.Error) as exc:
        database_error(checks, "start", exc, check_command())
        return None
    finally:
        try:
            run_db.close()
        except Exception:  # noqa: BLE001
            pass
    checks.items.extend(plan_checks(plan, skip_codes=PLAN_SKIP))
    return plan


def _changed_report(config_label: str, checks: Checklist, seen: _Seen, found: _Found, options: InitOptions,
                    expect: Optional[str]) -> Report:
    """The apply phase refused (S33): the would-change list differs from the one shown."""
    phases = found.phases or _Phases()
    heading, lines = would_change_section(phases.changes)
    data = {**_data(seen, found, options, checks), "code": CHANGED_SINCE_SHOWN, "expected": expect}
    return Report(command="init", config=config_label, checks=list(checks.items), facts=_facts(found, seen),
                  sections=[(heading[:-1] + " now:", lines)],
                  verdict="what init would change changed since it was shown; nothing was written",
                  next_note="see the new list", next=(dfr(*options.rerun()),),
                  subject="init", exit_code=2, data=data)


# ----------------------------------------------------------------------------- the report


def _report(config_label: str, checks: Checklist, seen: _Seen, found: _Found, options: InitOptions) -> Report:
    phases = found.phases or _Phases()
    checking = phases.phase == "check"
    failures = checks.failures
    plan = found.plan
    again = dfr(*options.rerun(started=seen.started))
    dsql_down = bool(failures) and seen.started and all(_out_of_reach(f) for f in failures)
    running = seen.running or (plan is not None and plan.running is not None)
    note: Optional[str]
    commands: tuple[Command, ...] = ()
    closing: Optional[str] = None
    sections: list[tuple[str, list[str]]] = []
    if phases.stopped is not None:
        verdict = f"init stopped: {phases.stopped}"
        note, commands = f"fix {_these(len(failures))} above, then run init again", (again,)
        written = [f"  {line}" for line in phases.applied] or ["  nothing"]
        if phases.withdrawn and seen.record is not None:
            written += prose_lines(f"the pass of {_utc(seen.record.passed_at)} is withdrawn: replication does not "
                                   "start until init passes", indent=0, hang=0, width=76)
        sections.append(("written before it stopped:", written))
        exit_code = ExitCode.RUNTIME_ERROR
    elif seen.frozen:
        # check's words for the state (V2-01: one state, one wording), init's lead painted.
        verdict = _FROZEN_VERDICT
        matter = [f for f in failures if f.label in _FROZEN_ITEMS]
        if matter:
            note, commands = f"fix {_these(len(matter))} above, then run init again", (again,)
        else:
            # Nothing to run: a closing sentence, not a next: without a command (V2-10 a); the
            # document's next.note is as it was.
            if failures:
                note = ("nothing to start: the target belongs to the application now; the failed items above are "
                        f"about replicating from DSQL and need no fix while frozen {_RETURNING}")
                closing = ("the failed items above are about replicating from DSQL and need no fix while frozen "
                           f"{_RETURNING}")
            else:
                note = f"nothing to start: the target belongs to the application now {_RETURNING}"
                closing = f"the target belongs to the application now {_RETURNING}"
        exit_code = ExitCode.RUNTIME_ERROR if failures else ExitCode.OK
    elif dsql_down:
        verdict = "init: DSQL could not be checked; replication does not need it"     # X3: 61 columns
        if running:
            # Nothing to do: a closing sentence, not a next: without a command (V2-10 a). What reads
            # is the replicator (the run words of 2026-12-24, decision 9).
            note = closing = "replication is on; the replicator reads Kinesis, not DSQL"
        else:
            note, commands = "start replication: the replicator reads Kinesis, not DSQL", (dfr("start"),)
        exit_code = 3
    elif failures:
        verdict = verdict_text("init", checks.items, passed="would pass" if checking else "passed",
                               failed="would fail" if checking else "failed")
        note, commands = f"fix {_these(len(failures))} above, then run init again", (again,)
        if not found.opened:
            note = f"{note} ({ONCE_IT_CONNECTS})"
        exit_code = ExitCode.RUNTIME_ERROR
    else:
        verdict = _passed_verdict(checks.items, running, would=checking)
        note, commands = _next_after_pass(seen, found, running)
        exit_code = ExitCode.OK
    if checking and not phases.blocked:
        sections.insert(0, would_change_section(phases.changes))
    items = [_stream_failed(item, seen) if item.code == "cdc_stream_failed" else item
             for item in checks.items]
    if failures and not dsql_down:
        # The plan's "dfr start would start replication" is as if this init passed: it did not.
        items = [item for item in items if not (item.label == "start" and item.state == "ok" and item.code is None
                                                and item.detail == START_WOULD)]
    return Report(command="init", config=config_label, checks=items, facts=_facts(found, seen),
                  next_note=note, next=commands, verdict=verdict, subject="init", exit_code=int(exit_code),
                  data=_data(seen, found, options, checks), sections=sections,
                  more_note=NOT_RUN if failures and not found.opened else None, closing=closing)


def _data(seen: _Seen, found: _Found, options: InitOptions, checks: Checklist) -> dict[str, Any]:
    """The document's ``data``: what init found, and the two phases' (S14, S33): the would-change
    list and its digest, whether a check blocks the apply phase, and what the apply phase wrote."""
    del options
    phases = found.phases or _Phases()
    changes = phases.changes
    data: dict[str, Any] = {
        "first": seen.first, "started": seen.started, "frozen": seen.frozen, "baseline": found.baseline,
        "phase": phases.phase, "would_change": [change.as_json() for change in changes],
        "digest": changes_digest(changes), "blocked": phases.blocked,
        "migration_needed": any(item.label == "migration" and item.state != "ok" for item in checks.items),
        "meta_version": phases.meta_version, "meta_latest": schema.latest_version(),
        "init_passed_at": seen.record.passed_at.isoformat() if seen.record is not None else None}
    if found.cfg.target.existing:
        data["fk_children"] = list(found.fk_children)       # existing_lines' bullet (NC-60)
    if phases.phase == "all":
        data["applied"] = list(phases.applied)
        if phases.stopped is not None:
            data.update(stopped=phases.stopped, withdrawn=phases.withdrawn)
    return data


def _out_of_reach(item: Check) -> bool:
    """A failure about DSQL that only says it could not be read (D28). A CDC stream that was read and
    found FAILED, or delivering to another Kinesis stream, is a judgement with its own fix: init fails."""
    if item.label not in DSQL_LABELS:
        return False
    return not (item.label == "CDC stream" and item.kind is None)


def _items(n: int) -> str:
    return count(n, "item")


def _n(n: int, noun: str) -> str:
    """``1 table``, ``2 tables`` (X15: no ``(s)`` on a screen)."""
    return count(n, noun)


def _be(n: int, one: str = "is", many: str = "are") -> str:
    """The verb that goes with ``n``: ``is``/``are``, ``differs``/``differ``."""
    return one if n == 1 else many


def _these(n: int) -> str:
    """``the item`` or ``the 2 items``: what ``next:`` says to fix (X18)."""
    return "the item" if n == 1 else f"the {count(n, 'item')}"


def _passed_verdict(items: Sequence[Check], running: bool, *, would: bool = False) -> str:
    """``init passed; dfr start would start replication`` (and how many items need a look); the
    check phase's ``init would pass; …``."""
    from .. import runnable

    looks = sum(1 for item in items if item.state == "warn")
    # A rehearsal's (dfr --config NAME): its foreground dfr run, never dfr start (D-UX-1 of batch
    # D's review).
    starts = f"{runnable.shown('dfr run')} would start" if runnable.CONTEXT else "dfr start would start replication"
    verdict = ("init would pass; " if would else "init passed; ") + ("replication is on" if running else starts)
    if looks:
        verdict += f"; {looks} item{'s need' if looks != 1 else ' needs'} a look"
    return verdict


def _next_after_pass(seen: _Seen, found: _Found, running: bool) -> tuple[str, tuple[Command, ...]]:
    """One command (S29): ``dfr start`` starts replication, checking first, and before the first
    start tries the conversion (S13); while replication is on it restarts it with a configuration
    init checked now (S8). The deadline before the first start; snapshot mode then loads the
    tables."""
    plan = found.plan
    cfg = found.cfg
    if running:
        record = seen.record
        configured = found.configured or cfg
        if record is not None and record.digests and record.digests != init_record.pending(
                configured, build=None).digests:
            return ("replication runs with the configuration it started with; dfr start restarts it with this "
                    "one (it shows what changes, then asks)", (dfr("start"),))
        return "see how it is doing", (dfr("status"),)
    if seen.started:
        return "start replication", (dfr("start"),)
    start_before = plan.start_before if plan is not None else None
    when = (deadline_note(start_before, datetime.now(timezone.utc)) if start_before is not None
            else "start replication")
    if cfg.baseline.mode == "snapshot":
        return f"{when}, then load the tables from DSQL", (dfr("start"), RESYNC_ALL)
    return f"{when}; it tries the conversion first", (dfr("start"),)


def _utc(moment: datetime) -> str:
    """A moment a person reads (STYLE rule 4): ``04:59 UTC`` today, else ``2026-12-03 04:59 UTC``."""
    return when_text(moment, datetime.now(timezone.utc), ago=False)


def _facts(found: _Found, seen: _Seen) -> list[Fact]:
    """What init found, shown with --verbose: the target, the files, DSQL, the streams, the tables,
    the baseline, and where and until when the replicator reads."""
    cfg = found.cfg
    facts: list[Fact] = []
    target: list[str] = []
    if found.writer:
        made = (" (made by dfr setup clone)" if found.made_by_clone else
                " (target.existing)" if cfg.target.existing else "")
        target.append(f"writer {found.writer}{made}")
    if cfg.target.clone_of:
        target.append(f"clone of {cfg.target.clone_of}")
    target.append(f"TLS {cfg.target.tls}")
    if not found.writer and not cfg.target.clone_of:
        # The fact names the target by its writer or its original; host:port only when it knows
        # neither: the target item names host:port, connected or not. Last, where a long endpoint
        # is a word alone on its line (the 76-column rule's one-word lines; re-test Q-46).
        target.append(f"{cfg.target.host}:{cfg.target.effective_port}")
    facts.append(Fact("target", " · ".join(target)))
    if found.loaded is not None:
        files = found.loaded.label()
        clone = found.loaded.layer(CLONE_DROP_IN)
        if clone is not None and clone.written_by:
            files += f" ({clone.written_by}" + (f", {_written_at(clone.written_at)}" if clone.written_at else "") + ")"
        facts.append(Fact("configuration", files))
    if found.dsql:
        canary_note = f" · canary {cfg.source.canary_schema}.{CANARY_TABLE}" if cfg.evidence.canary else ""
        facts.append(Fact("DSQL", found.dsql + canary_note))
    if found.cdc is not None:
        # No retention: the Kinesis item says `kept 168h` (re-test Q-49).
        into = found.cfg.source.kinesis_stream_arn.rsplit("/", 1)[-1]
        facts.append(Fact("CDC stream", f"{found.cdc.stream_id} ({found.cdc.status}) into {into}"))
    if found.counts is not None:
        why = " (mapping.include_schemas)" if found.counts.get("excluded") and cfg.mapping.include_schemas else ""
        facts.append(Fact("tables", tables_text(found.counts) + why))
    baseline = _baseline_fact(cfg, found.baseline, seen)
    if baseline:
        facts.append(Fact("baseline", baseline))
    plan = found.plan
    # The plan's when there is one (the apply phase's wins), else a fresh start's (before
    # _dfr_meta).
    reads = plan.reads_from if plan is not None else found.reads_from
    if reads:
        facts.append(Fact("reads from", with_margin(reads)))       # 5m before cutover_at
    if plan is not None and plan.start_before is not None:
        left = deadline_note(plan.start_before, datetime.now(timezone.utc)).split(" (in ", 1)[-1].rstrip(")")
        hours = f"; Kinesis retention {plan.retention_hours}h" if plan.retention_hours else ""
        facts.append(Fact("start before", f"{_utc(plan.start_before)} (in {left}{hours})"))
    return facts


def _written_at(text: str) -> str:
    """The drop-in header's time (``2026-12-01T05:02:11Z``) as rule 4's moment: ``05:02 UTC`` today,
    else ``2026-12-01 05:02 UTC`` (re-test Q-49)."""
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text
    return _utc(moment) if moment.tzinfo else text


def _baseline_fact(cfg: ReplicatorConfig, baseline: Mapping[str, Any], seen: _Seen) -> Optional[str]:
    if seen.started:
        return "checked by the first init"
    if cfg.baseline.mode == "snapshot":
        return "snapshot: the tables are loaded from DSQL once replication is on"
    parts = []
    if baseline.get("tables") is not None:
        differ = baseline.get("differ") or []
        tables = count(int(baseline["tables"]), "table")
        accepted = " (accepted)" if baseline.get("accepted") else ""
        parts.append(f"row counts differ in {len(differ)} of {tables}{accepted}" if differ
                     else f"row counts match in {tables}")
    if baseline.get("migration"):
        parts.append("migration confirmed")
    # No "declared: ": it read as "said to be so" (re-test Q-48); with nothing counted the mode stays.
    return " · ".join(parts) if parts else "declared"


# ----------------------------------------------------------------------------- the configuration


def _loaded(cfg: ReplicatorConfig) -> Any:
    """The files and origins of this configuration (``loader.last_loaded()``), when the last load of
    this process is this configuration; None otherwise (a test, a model built in code)."""
    try:
        from ..config import loader

        loaded = loader.last_loaded()
    except Exception:  # noqa: BLE001 - only the facts and the origin checks use it
        return None
    return loaded if loaded is not None and loaded.config == cfg else None


def _origin_drop_in(loaded: Any, dotted: str) -> Optional[str]:
    if loaded is None:
        return None
    try:
        return loaded.origin(dotted).drop_in
    except Exception:  # noqa: BLE001
        return None


def _admin_user(cfg: ReplicatorConfig, loaded: Any) -> bool:
    """The replicator's account is the cluster's admin user (RDS MasterUsername): its secret is
    RDS-managed, or was written by dfr setup clone (D26)."""
    secret = cfg.target.credentials.secret_arn or ""
    return ":secret:rds!" in secret or _origin_drop_in(loaded, "target.credentials.secret_arn") == CLONE_DROP_IN


def _notices(cfg: ReplicatorConfig, checks: Checklist) -> None:
    """Who is told when the verdict changes: the replicator's SNS notices. Without a topic nobody is
    (D48): a note with the command, never a look."""
    arn = cfg.observability.sns_topic_arn
    if arn:
        checks.add("ok", "notices", f"verdict changes go to {arn.rsplit(':', 1)[-1]} ({cfg.observability.sns_region})")
        return
    # NS3: the host may publish to the topic only once the preparation ran with it in the file, so
    # the note names the preparation after the setting (the 2026-12-07 output review). A note: the
    # full rendering's only (--verbose and the record).
    checks.add("info", "notices", "no SNS topic: nobody is told when the verdict changes",
               "to be told, set one, then run the preparation again",
               commands=(dfr("config", "set", "observability.sns_topic_arn=<sns-topic-arn>"),))


def _short(value: Any) -> str:
    text = json.dumps(value, default=str) if not isinstance(value, str) else value
    return text if len(text) <= 60 else text[:57] + "…"


def _configuration(cfg: ReplicatorConfig, loaded: Any, checks: Checklist, options: init_checks.CheckOptions) -> None:
    """The configuration's warnings, and the values of config.yaml another layer replaced (OP12): the
    clone's are by design (a note), the tool's other drop-in, a DFR__ variable and --set need a look."""
    warnings = cfg.warnings()
    checks.add("ok", "configuration", f"{cfg.target.engine} target, {count(len(warnings), 'warning')}")
    for warning in warnings:
        checks.add("warn", "configuration", warning)
    if loaded is None:
        return
    try:
        replaced = loaded.replaced()
    except Exception:  # noqa: BLE001 - a hint only
        return
    from .config_cmd import switched

    for item in replaced:
        what = f"{item.dotted}: config.yaml says {_short(item.value)}, {item.winner.label(loaded.base)} sets " \
               f"{_short(item.effective)}"
        mode = switched(item, loaded)
        if mode is not None:
            # A mode switch dfr configure wrote (batch F, NC-54): no remedy puts the value back.
            checks.add("info", "configuration", f"{what}: {mode}", verbose=True)
        elif item.kind in ("clone", "operator"):
            checks.add("info", "configuration", what, verbose=True)
        elif item.kind == "local":
            checks.add("warn", "configuration", what, "the tool's drop-in sets it; to use config.yaml's value again, "
                       "take it out, then check again", commands=(config_unset(item.dotted), options.again()))
        elif item.kind == "environment":
            checks.add("warn", "configuration", what, "the environment sets it: to use config.yaml's value, remove "
                       f"{item.winner.name} from the env file")
        else:
            checks.add("warn", "configuration", what, "given with --set: it holds for this command only")


# ----------------------------------------------------------------------------- AWS and DSQL


def _check_aws(cfg: ReplicatorConfig, services: Services, checks: Checklist,
               options: InitOptions) -> tuple[Optional[KinesisStreamInfo], Optional[CdcStreamInfo]]:
    src = cfg.source
    opts = options.check_options()
    kinesis: Optional[KinesisStreamInfo] = None
    try:
        kinesis = services.aws.kinesis_stream(src.kinesis_stream_arn)
    except ReplicatorError as err:
        checks.add_error("Kinesis stream", err)
    else:
        name: Optional[str] = None
        if kinesis.status in _KINESIS_USABLE:
            # F17: one passed line, ``dfr (ACTIVE): kept 168h, records up to 10 MiB``.
            name = f"{kinesis.arn.rsplit('/', 1)[-1]} ({kinesis.status})"
        else:
            checks.add("fail", "Kinesis stream", f"{kinesis.arn} is {kinesis.status}",
                       "wait until the stream is ACTIVE, then check again", commands=(opts.again(),))
        init_checks.kinesis_settings(cfg, kinesis, checks, opts, name=name)
    try:
        cdc = (services.aws.cdc_stream(src.cluster_id, src.cdc_stream_id) if src.cdc_stream_id
               else find_cdc_stream(services.aws, src.cluster_id, src.kinesis_stream_arn))
    except ReplicatorError as err:
        checks.add_error("CDC stream", err)
        return kinesis, None
    label = f"{cdc.stream_id} on cluster {cdc.cluster_id}" + ("" if src.cdc_stream_id else
                                                              " (found by its Kinesis stream)")
    if cdc.status in {"FAILED", "DELETING", "DELETED"}:
        # NS5: the stream's own script, then the host's steps under "then: [host]:" (_stream_failed
        # leaves them out before replication started). A file that names the stream's id gets the
        # new id in the note: an id to fill in is no command to paste (runnable_checks).
        note = STREAM_NOTE + (STREAM_ID_NOTE if src.cdc_stream_id else "")
        checks.add("fail", "CDC stream", f"{label} is {cdc.status}", note, commands=_rebuild_commands(),
                   code="cdc_stream_failed")
    elif cdc.status == "IMPAIRED":
        checks.add("warn", "CDC stream", f"{label} is IMPAIRED ({cdc.error or 'no reason given'})",
                   "DSQL retries by itself once the cause is fixed (see the DSQL CDC troubleshooting guide)")
    elif cdc.status == "CREATING":
        checks.add("warn", "CDC stream", f"{label} is still CREATING",
                   "changes committed before it becomes ACTIVE are not captured")
    else:
        # One parenthesis (re-test Q-49): (ACTIVE, found by its Kinesis stream).
        found_by = "" if src.cdc_stream_id else ", found by its Kinesis stream"
        checks.add("ok", "CDC stream", f"{cdc.stream_id} on cluster {cdc.cluster_id} ({cdc.status}{found_by})")
    if cdc.kinesis_arn and cdc.kinesis_arn != src.kinesis_stream_arn:
        checks.add("fail", "CDC stream", f"delivers to {cdc.kinesis_arn}, not the configured {src.kinesis_stream_arn}",
                   "point source.kinesis_stream_arn at the stream this CDC stream writes to, then check again",
                   commands=(dfr("config", "set", f"source.kinesis_stream_arn={cdc.kinesis_arn}"), opts.again()))
    return kinesis, cdc


STREAM_NOTE = "it cannot recover: create a new one into the same Kinesis stream (runbook, CDC stream FAILED)"
# With source.cdc_stream_id in the file (runbook (f)): the step in words, since the id is only known
# once the script made the stream.
STREAM_ID_NOTE = "; then set source.cdc_stream_id to the new stream's id"


def _rebuild_commands() -> tuple[Command, ...]:
    """A FAILED CDC stream (NS5, runbook (f)): ``./dfr-run stream`` in the admin shell, then on the
    host the checkpoints from the new stream's oldest record, the start and the reload. The new id
    of a file that names one is the note's (``STREAM_ID_NOTE``), never ``dfr config set
    "source.cdc_stream_id=<new-id>"``: a command is pasted as printed (the 2026-12-07 output
    review, finding NS5)."""
    from ..runnable import rebuild_after_stream_replaced_commands

    return (run_command("stream"), *rebuild_after_stream_replaced_commands())


def _stream_failed(item: Check, seen: _Seen) -> Check:
    """Before replication started there is nothing to read again or reload: the stream's script
    alone, init then checks again (NS5)."""
    if seen.started:
        return item
    return replace(item, commands=tuple(command for command in item.commands if command.where != "host"))


def _check_dsql(cfg: ReplicatorConfig, services: Services, checks: Checklist,
                options: init_checks.CheckOptions, *, phases: Optional[_Phases] = None) -> Optional[TargetDb]:
    """Connect as the replicator's DSQL role, and see that the canary table and its row are there
    (19-6): the check phase only reads (``canary.table_ready``); creating them is the apply
    phase's first step (the likeliest privilege failure, and nothing on the target yet)."""
    src = cfg.source
    try:
        dsql = services.open_dsql(cfg)
    except ReplicatorError as err:
        checks.add_error("DSQL", err)
        return None
    where, _, role = dsql.description.rpartition(" as ")
    checks.add("ok", "DSQL", f"connected as {role} to {where}" if where else f"connected to {dsql.description}")
    if not cfg.evidence.canary:
        checks.add("warn", "canary", "evidence.canary is off: replication lag (RPO) is not measured")
        return dsql
    name = f"{src.canary_schema}.{CANARY_TABLE}"

    def prepare() -> None:
        try:
            created = canary.ensure_table(dsql, src.canary_schema)
        except (psycopg.Error, ReplicatorError) as exc:
            _canary_failed(cfg, dsql, checks, exc, options)
            return
        checks.add("ok", "canary", f"{name} {'created' if created else 'ready'}")

    if phases is None:
        prepare()
        return dsql
    try:
        ready = canary.table_ready(dsql, src.canary_schema)
        # The list names the schema ensure_table creates too (re-test Q-52); read only when needed.
        schema_there = ready or canary.schema_exists(dsql, src.canary_schema)
    except (psycopg.Error, ReplicatorError) as exc:
        _canary_failed(cfg, dsql, checks, exc, options)
        return dsql
    if ready:
        checks.add("ok", "canary", f"{name} ready")
    else:
        what = (f"the canary table {name}" if schema_there
                else f"the schema {src.canary_schema} and its canary table {name}")
        _later(phases, checks, _CANARY, "canary", prepare, changes=(Change(IN_DSQL, f"create {what}"),),
               written=f"created {what} in DSQL", target=False)
    return dsql


def _canary_failed(cfg: ReplicatorConfig, dsql: TargetDb, checks: Checklist, exc: BaseException,
                   options: init_checks.CheckOptions) -> None:
    src = cfg.source
    _rollback(dsql)
    detail = getattr(exc, "what", None) or str(exc).strip()
    checks.add("fail", "canary", f"cannot prepare {src.canary_schema}.{CANARY_TABLE}: {detail}",
               f"as the DSQL admin role run CREATE SCHEMA {src.canary_schema}; GRANT USAGE, CREATE ON SCHEMA "
               f"{src.canary_schema} TO {src.database_role}; then check again", commands=(options.again(),))


def _collect_dsql(cfg: ReplicatorConfig, dsql: TargetDb, checks: Checklist,
                  options: init_checks.CheckOptions) -> Optional[CatalogSnapshot]:
    try:
        snapshot = collect_dsql_catalog(dsql, cfg.source.cluster_id)
    except Exception as exc:  # noqa: BLE001 - reported with what to check
        dsql.rollback()
        checks.add("fail", "DSQL catalog", f"cannot read information_schema: {str(exc).strip()[:300]}",
                   f"as the DSQL admin role, grant {cfg.source.database_role} SELECT on the replicated tables, then "
                   "check again", commands=(options.again(),))
        return None
    tables = sum(1 for t in snapshot.tables.values() if t.name != CANARY_TABLE)
    checks.add("ok", "DSQL catalog", f"{count(tables, 'table')} read")
    return snapshot


# ----------------------------------------------------------------------------- the target


def _check_run_account(cfg: ReplicatorConfig, services: Services, checks: Checklist,
                       options: init_checks.CheckOptions, *, admin_user: bool = False) -> tuple[Optional[str], bool]:
    """The replicator's account can connect and apply the replication session settings (20-3, 15-4).
    Returns its user name as the server reports it (None when it cannot connect), and whether it
    connected."""
    try:
        run_db = services.open_target(cfg)
    except ReplicatorError as err:
        checks.add_error("account", err)
        _iam_hint(cfg, cfg.target.credentials, "account", checks)
        return None, False
    try:
        account = read_account(run_db)
        try:
            apply_session(run_db, settings_for(cfg.target.engine, cfg.policy.zero_date))
        except SessionSetupError as err:
            grant = init_checks.grant_for_session(cfg.target.engine, account.user)
            checks.add("fail", "account", f"{account.user} cannot apply the replication session settings: "
                       f"{err.why or err.what}",
                       (f"as an administrator run {grant} then check again" if grant else err.action),
                       commands=(options.again(),) if grant else err.commands)
            return account.user, True
        checks.add("ok", "account", f"{account.user} applies the replication session settings")
        init_checks.account(account, checks, admin_user=admin_user, existing=cfg.target.existing,
                            engine=cfg.target.engine)
        return account.user, True
    finally:
        run_db.close()


def meta_grants(user: str) -> list[str]:
    """What the replicator's PostgreSQL account needs on ``_dfr_meta`` (15-4): DML on its tables,
    USAGE on its sequences (dlq ids), and the same on the tables a later migration creates."""
    role = init_checks.pg_role(user)
    return [f"GRANT USAGE ON SCHEMA {META_SCHEMA} TO {role}",
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {META_SCHEMA} TO {role}",
            f"GRANT USAGE ON ALL SEQUENCES IN SCHEMA {META_SCHEMA} TO {role}",
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA {META_SCHEMA} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES "
            f"TO {role}",
            f"ALTER DEFAULT PRIVILEGES IN SCHEMA {META_SCHEMA} GRANT USAGE ON SEQUENCES TO {role}"]


def _grant_meta(db: TargetDb, run_user: Optional[str], checks: Checklist,
                options: Optional[init_checks.CheckOptions] = None, *, phases: Optional[_Phases] = None,
                host: str = "") -> bool:
    """PostgreSQL: grant the replicator's account DML on ``_dfr_meta``, as the admin account that
    created it.

    ``_dfr_meta`` does not exist before the first init, so no setup step run earlier can grant on
    it, and a separate step after the first init made that init fail by design: a failure the
    operator is told to expect teaches them to ignore failures. Every init checks, after its
    migration, and grants only what is missing: the tables a migration adds are covered, an init
    whose replicator's account already has it all neither fails on an admin that cannot grant nor
    rewrites the catalog rows of hot tables, and the replicator itself stays at DML (15-4). On MySQL
    the setup grants on the ``_dfr_meta`` database before it exists. Returns False when the GRANTs
    failed; their statements are then in the failed item's note. With ``phases`` (the check phase)
    the GRANTs wait for the apply phase, right after ``_dfr_meta`` (a store not created yet lacks
    them all), and the replicator's privileges on it are checked then."""
    options = options or init_checks.CheckOptions()
    if db.dialect.is_mysql or run_user is None:
        return True
    admin = read_account(db).user
    if run_user == admin:
        return True                                 # one account for everything: it owns _dfr_meta
    exists = phases is None or phases.meta_version > 0
    if exists and not _meta_privileges_missing(db, run_user):
        return True                                 # the privilege probe reports it
    statements = meta_grants(run_user)
    granted = [True]

    def grant() -> None:
        why: Optional[str] = None
        try:
            for statement in statements:
                db.execute(statement)
            db.commit()
        except psycopg.Error as exc:
            db.rollback()
            why = str(exc).strip()[:200]
        # GRANT by an account that does not own _dfr_meta but holds privileges on it only warns and
        # grants nothing: success is what the replicator's account holds afterwards, not the GRANT's
        # result.
        if why is None and _meta_privileges_missing(db, run_user):
            why = f"{admin} does not own {META_SCHEMA}, so its GRANTs did not grant it all"
        if why is not None:
            checks.add("fail", "account", f"cannot grant {run_user} DML on {META_SCHEMA}: {why}",
                       _as_owner(db, admin, statements) + "; then check again", commands=(options.again(),))
            granted[0] = False
            return
        checks.add("ok", "account", f"{run_user} granted DML on {META_SCHEMA}")

    if phases is not None:
        phases.meta_later = True
    _later(phases, checks, _GRANTS, "account", grant,
           changes=(Change(host, f"grant {run_user} DML on {META_SCHEMA}"),),
           written=f"granted {run_user} DML on {META_SCHEMA}")
    return granted[0]


def _meta_privileges_missing(db: TargetDb, user: str) -> bool:
    """Whether ``user`` lacks any of what meta_grants gives on the existing ``_dfr_meta``: schema
    USAGE, the four DML privileges on every table, USAGE on every sequence. Read through the
    admin connection (has_*_privilege takes the role), so the replicator's account needs no
    connection.
    The multi-privilege form of has_table_privilege is true when any one is held: each is asked."""
    row = db.fetchone(
        "WITH u AS (SELECT %s::text AS name) "
        "SELECT has_schema_privilege(u.name, n.oid, 'USAGE') AND coalesce(bool_and(CASE WHEN c.relkind = 'S' "
        "THEN has_sequence_privilege(u.name, c.oid, 'USAGE') "
        "ELSE has_table_privilege(u.name, c.oid, 'SELECT') AND has_table_privilege(u.name, c.oid, 'INSERT') "
        "AND has_table_privilege(u.name, c.oid, 'UPDATE') AND has_table_privilege(u.name, c.oid, 'DELETE') END), "
        "true) FROM u CROSS JOIN pg_namespace n "
        "LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'S') "
        "WHERE n.nspname = %s GROUP BY u.name, n.oid", (user, META_SCHEMA))
    db.rollback()
    return not (row and row[0])


def _as_owner(db: TargetDb, admin: str, statements: list[str]) -> str:
    """The statements as a note (the default screen shows a note whole), headed by who can run them:
    the owner of ``_dfr_meta``, normally the admin account."""
    try:
        row = db.fetchone("SELECT pg_get_userbyid(nspowner)::text FROM pg_namespace WHERE nspname = %s",
                          (META_SCHEMA,))
        db.rollback()
    except psycopg.Error:
        db.rollback()
        row = None
    owner = str(row[0]) if row and row[0] else admin
    return f"as {owner} run " + " ".join(f"{statement};" for statement in statements)


def _iam_hint(cfg: ReplicatorConfig, creds: Any, label: str, checks: Checklist) -> None:
    """What IAM authentication needs, in the note of the connection failure just reported: the default
    screen shows that note (a note of its own without commands would need --verbose)."""
    hint = init_checks.iam_auth_hint(cfg.target.engine, creds, cfg.target.existing)
    if not hint:
        return
    last = checks.items[-1] if checks.items else None
    if last is not None and last.label == label and last.state == "fail":
        note = f"{last.action.rstrip('.')}; {hint}" if last.action else hint
        checks.items[-1] = replace(last, action=note)
    else:
        checks.add("info", label, hint)


def _check_run_privileges(cfg: ReplicatorConfig, services: Services, db: TargetDb, mappings: Any,
                          checks: Checklist, pending: _Pending,
                          options: Optional[init_checks.CheckOptions] = None, *,
                          part: Literal["all", "tables", "meta"] = "all") -> None:
    """The replicator's account has DML on _dfr_meta and on every replicated table (15-4). On
    PostgreSQL a missing ``_dfr_meta`` privilege after init's own GRANTs (an admin account that does
    not own ``_dfr_meta`` gets a warning, not an error, from GRANT) comes with the statements.
    ``part``: the check phase probes the replicated ``tables`` alone while ``_dfr_meta`` is not
    created, migrated or granted yet; the apply phase then probes ``meta`` after those steps."""
    options = options or init_checks.CheckOptions()
    replicated_tables = [(m.target_schema, m.target_table, m.pk[0]) for m in mappings.tables.values()
                         if m.replicable and m.pk] if part != "meta" else []
    tables = (meta_tables(db) if part != "tables" else []) + replicated_tables
    try:
        run_db = services.open_target(cfg)
    except ReplicatorError:
        return                                      # reported by the account check
    try:
        missing = missing_privileges(run_db, tables)
        user = read_account(run_db).user
    finally:
        run_db.close()
    if part == "tables":
        missing = [m for m in missing if m.schema != META_SCHEMA]
    if missing:
        lines = describe_missing(missing, tables)
        detail = f"{user} lacks privileges that the replicator needs:\n" + "\n".join(lines[:10]) \
            + (f"\nand {len(lines) - 10} more" if len(lines) > 10 else "")
        note = "grant them (these are the statements), then check again"
        commands: tuple[Command, ...] = (dfr("setup", "sql"), options.again())
        if not db.dialect.is_mysql and any(m.schema == META_SCHEMA for m in missing):
            # init grants these itself (_grant_meta); setup sql does not print them.
            meta = (f"run the {META_SCHEMA} statements above" if pending.meta_grants_shown
                    else _as_owner(db, read_account(db).user, meta_grants(user)))
            if all(m.schema == META_SCHEMA for m in missing):
                note, commands = f"{meta}; then check again", (options.again(),)
            else:
                note = f"{meta}; grant the rest (these are the statements), then check again"
        checks.add("fail", "account", detail, note, commands=commands)
        return
    replicated = sum(1 for schema_name, _, _ in tables if schema_name != META_SCHEMA)
    if part == "tables":
        # _dfr_meta's own line is the apply phase's (part "meta"; re-test Q-50).
        checks.add("ok", "account", f"{user} can read and write {count(replicated, 'replicated table')}")
    elif part == "meta":
        checks.add("ok", "account", f"{user} can read and write _dfr_meta")
    else:
        checks.add("ok", "account", f"{user} can read and write _dfr_meta and "
                   f"{count(replicated, 'replicated table')}")


def _check_triggers(cfg: ReplicatorConfig, db: TargetDb, mappings: Any, target: CatalogSnapshot,
                    checks: Checklist, pending: _Pending, facts: Optional[ServerFacts] = None, *,
                    frozen: bool = False, dsql_catalog: Optional[CatalogSnapshot] = None,
                    exists: bool = True) -> None:
    """Report triggers and decide what to do with them (20-13~15).

    On a frozen target (D95) the triggers on replicated tables are the application's: rollback
    re-created them, or a DBA did. They are left in place (``_drop_triggers`` says so). A saved
    trigger that is not on the target is one the application writes without: that is warned.
    ``dsql_catalog``: the DSQL catalog this init read (the check phase has not cached it yet);
    ``exists`` False: no ``_dfr_meta`` yet, so nothing was saved."""
    found = triggers.mapped(mappings, target)
    if cfg.target.engine == "aurora-postgresql":
        if frozen:
            return                      # nothing is replicated any more for a trigger to fire on
        firing = triggers.firing_under_replica(found)
        if firing:
            fires = _be(len(firing), "fires", "fire")
            it, they = ("it", "it") if len(firing) == 1 else ("them", "they")
            checks.add("warn", "triggers", f"{_n(len(firing), 'trigger')} {fires} even for replicated changes "
                       "(ENABLE REPLICA / ENABLE ALWAYS): " + listed([t.name for t in firing], 5),
                       f"make {it} skip replicated changes unless {they} must run for them: ALTER TABLE ... "
                       "ENABLE TRIGGER <name>")
        elif found:
            checks.add("ok", "triggers", f"{_n(len(found), 'trigger')}; replication sessions skip "
                       f"{'it' if len(found) == 1 else 'them'} (session_replication_role = replica)")
        return
    waiting = triggers.saved(db, pending_only=True) if exists else []
    db.rollback()
    present = {t.name for t in found}
    # Saved and not on the target: on a frozen target the application writes without them. (With
    # rollback.restore_triggers: false a DBA creates them by hand, so they stay pending when present.)
    missing = [t for t in waiting if t.name not in present]
    recreate = bool(missing) if frozen else bool(found or waiting)
    if recreate and facts is not None and facts.binlog not in (None, "OFF") \
            and not facts.log_bin_trust_function_creators:
        checks.add("fail", "binlog", "rollback cannot re-create the saved triggers while the binlog is on and "
                   "log_bin_trust_function_creators is 0",
                   init_checks.log_bin_note(cfg.target.existing) if cfg.target.existing else
                   "set log_bin_trust_function_creators = 1 in the parameter group")
    if frozen and missing:
        finish = dfr("rollback")                    # in a terminal it offers to finish the rollback (D36)
        how = ("finishing the rollback re-creates them" if cfg.rollback.restore_triggers
               else "finishing the rollback prints their statements (rollback.restore_triggers: false): create "
                    "them as their definer")
        checks.add("warn", "triggers", f"{_n(len(missing), 'saved trigger')} {_be(len(missing), 'is', 'are')} not on "
                   f"the target: the application writes without {'it' if len(missing) == 1 else 'them'}: "
                   + listed([t.name for t in missing], 5), how, commands=(finish,))
    if not found:
        if frozen:
            return
        if waiting:
            checks.add("info", "triggers", f"{_n(len(waiting), 'trigger')} saved and dropped; rollback --apply "
                       f"creates {'it' if len(waiting) == 1 else 'them'} again")
        return
    pending.drop_triggers = found
    pending.lock_wait = triggers.LOCK_WAIT_SECONDS if cfg.target.existing else None
    if cfg.target.existing and not frozen:
        me = db.fetchone("SELECT CURRENT_USER()")
        init_checks.existing_triggers(cfg, [t.trigger.definer or "" for t in found],
                                      str(me[0]) if me is not None and me[0] is not None else None, checks)
    cached = dsql_catalog or (load_catalog(db, "dsql") if exists else None)
    pending.target_schemas = target_schemas(cfg, cached or target)
    db.rollback()


def _drop_triggers(db: TargetDb, pending: _Pending, checks: Checklist,
                   options: Optional[init_checks.CheckOptions] = None) -> lease.LeaseState:
    """Save and drop the triggers init found, unless the target is frozen. The freeze is read
    here, right before the drop, not only when init started: a rollback that froze the target
    while init ran has re-created the triggers the application needs (18-10, D95). Returns
    the state read."""
    options = options or init_checks.CheckOptions()
    state = lease.read_state(db)
    db.rollback()
    if state.frozen_at is not None:
        number = len(pending.drop_triggers)
        checks.add("info", "triggers", f"replication is frozen: {_n(number, 'trigger')} on replicated tables "
                   f"{_be(number)} the application's and {_be(number, 'stays', 'stay')} in place")
        return state
    if checks.failures:
        checks.add("info", "triggers", f"{_n(len(pending.drop_triggers), 'trigger')} will be saved and dropped "
                   "once the failures above are fixed")
        return state
    try:
        dropped = (triggers.save_and_drop(db, pending.drop_triggers, lock_wait=pending.lock_wait)
                   if pending.lock_wait is not None else triggers.save_and_drop(db, pending.drop_triggers))
    except triggers.TriggerLockWait as waited:
        # The trigger is still there and its saved row is gone: the next init saves it again (NC-39).
        kept = waited.kept
        checks.add("fail", "triggers", f"the drop of {waited.name} waited {waited.seconds}s for a transaction on "
                   f"{waited.table}: it is still there; {kept} saved before it {'stays' if kept == 1 else 'stay'} "
                   "saved", "run it again when the table is quiet", commands=(options.again(),),
                   code="trigger_lock_wait")
        return state
    except (psycopg.Error, mysql.connector.Error) as exc:
        db.rollback()
        checks.add("fail", "triggers", f"cannot save and drop the triggers: {str(exc).strip()[:300]}",
                   "the init account needs the TRIGGER privilege on the replicated databases (these are the "
                   "grants); then check again", commands=(dfr("setup", "sql"), options.again()), code="triggers")
        return state
    save_catalog(db, collect_target_catalog(db, pending.target_schemas))
    db.commit()
    checks.add("ok", "triggers", f"saved and dropped {_n(len(dropped), 'trigger')}; rollback --apply creates "
               f"{'it' if len(dropped) == 1 else 'them'} again")
    return state


# ----------------------------------------------------------------------------- the mapping and the baseline


def _check_mapping(cfg: ReplicatorConfig, services: Services, db: TargetDb, dsql: Optional[TargetDb],
                   fresh: Optional[CatalogSnapshot], cdc: Optional[CdcStreamInfo], checks: Checklist,
                   options: InitOptions, opts: init_checks.CheckOptions, facts: Optional[ServerFacts],
                   pending: _Pending, *, first: bool, frozen: bool = False, running: bool = False,
                   progress: Optional[TextIO] = None, found: Optional[_Found] = None,
                   steps: Optional[_Steps] = None) -> Optional[MappingSet]:
    """Cache both catalogs, derive and report the mapping, check the baseline (17-1~5, 12-7, 12-8,
    2-4-3). ``first``: replication has not started. ``running``: the replicator holds the lease; it
    reads the tables excluded at init only when it starts. Returns the mapping, or None when it
    could not be derived."""
    found = found or _Found(cfg)
    exists = found.phases is None or found.phases.meta_version > 0
    cached = load_catalog(db, "dsql") if exists else None
    db.rollback()
    if fresh is None:
        if cached is None:
            checks.add("fail", "mapping", "no DSQL catalog: it is read from DSQL on the first init",
                       "fix the DSQL connection above, then check again", commands=(opts.again(),))
        else:
            # A moment a person reads, never isoformat() (STYLE rule 4); MySQL's DATETIME is UTC.
            taken = cached.taken_at if cached.taken_at.tzinfo else cached.taken_at.replace(tzinfo=timezone.utc)
            checks.add("warn", "mapping", f"DSQL unreachable: keeping the DSQL catalog cached at "
                       f"{when_text(taken, datetime.now(timezone.utc))}")
        return None
    if cached is not None and cached.server.get("cluster_id") not in (None, cfg.source.cluster_id):
        if cfg.target.existing:
            # Another deployment's _dfr_meta on a database others use (NC-61): no reset.
            checks.add("fail", "mapping", f"the cached DSQL catalog belongs to cluster "
                       f"{cached.server.get('cluster_id')}: another dfr deployment uses {cfg.target.existing}",
                       stream_identity.ONE_PER_DATABASE, code=OTHER_SETUP_EXISTING)
            return None
        checks.add("fail", "mapping", f"the cached DSQL catalog belongs to cluster {cached.server.get('cluster_id')}",
                   "check the configuration; to switch clusters (every replication state is discarded), start over",
                   commands=(dfr("admin", "state", "reset"), dfr("init")), code="other_setup")
        return None
    known = known_tables(cached) if cached is not None else sorted(k for k, t in fresh.tables.items()
                                                                     if t.name != CANARY_TABLE)
    dsql_catalog = replace(fresh, server={**fresh.server, KNOWN_TABLES: known})
    target = collect_target_catalog(db, target_schemas(cfg, dsql_catalog))
    db.rollback()
    mappings = derive_mappings(dsql_catalog, target, cfg.mapping, cfg.target.engine, known_source_tables=known)
    found_counts = table_counts(mappings)
    summary = _summary(found_counts)
    # A misspelt exclusion excludes nothing and its table is replicated (or fails as infeasible):
    # said before the mapping verdict, which may stop here.
    named = [*cfg.mapping.exclude_tables, *cfg.mapping.exclude_columns]
    unmatched = sorted({k for k in named if k not in dsql_catalog.tables})
    if unmatched:
        patterns = any(ch in k for k in unmatched for ch in "*?")
        checks.add("warn", "mapping", f"mapping.exclude_tables or exclude_columns names {_n(len(unmatched), 'table')} "
                   f"the replicator does not see in DSQL: {listed(unmatched, 10)}",
                   ("patterns are not supported: list each table as schema.table, or name whole schemas in "
                    "mapping.include_schemas; " if patterns else "")
                   + "check the spelling (exact schema.table names): a name that matches no table excludes nothing")
    seen_schemas = {k.split(".", 1)[0] for k in dsql_catalog.tables}
    missing_schemas = sorted(set(cfg.mapping.include_schemas) - seen_schemas)
    if missing_schemas:
        # A misspelt schema excludes every table of the right one, and a rollback would lose them: a
        # fail, also for one name of several, with no mapping summary under it (re-test P-21). A
        # schema with no table the DSQL role can read is not seen either; the canary's own is not
        # named (the review of re-test batch 1, S4 and UX-5).
        theirs = sorted({k.split(".", 1)[0] for k, t in dsql_catalog.tables.items() if t.name != CANARY_TABLE})
        # Its first line is the screen's one-line row (conventions §2: ``✗ mapping: 1 schema of
        # mapping.include_schemas is not in DSQL: Ecommerce``, 73 cells); why, the record's.
        many = len(missing_schemas)
        checks.add("fail", "mapping", f"{_n(many, 'schema')} of mapping.include_schemas {_be(many)} not in DSQL: "
                   f"{listed(missing_schemas, 10)}\n"
                   f"the replicator does not see {'it' if many == 1 else 'them'} in DSQL: a misspelt name, or no "
                   "table the DSQL role can read",
                   "fix mapping.include_schemas, or let the DSQL role read its tables "
                   f"(it sees: {listed(theirs, 10) or 'no table'})")
        return None
    infeasible = mappings.infeasible
    recorded = init_exclusions(db) if exists else ()     # what an earlier init excluded (--exclude-unsupported-tables)
    db.rollback()
    kept = [m for m in infeasible if m.source_key in recorded or options.allow_infeasible]
    others = [m for m in infeasible if m not in kept]
    by_policy = cfg.mapping.on_infeasible == "exclude-table"
    # Not one DSQL table on the target is a wrong target.database or host, never something to
    # exclude: allowed, init would pass and the replicator replicate nothing.
    nothing = bool(infeasible) and _no_table_on_target(mappings)
    if nothing or (others and not by_policy):
        blocking = infeasible if nothing else others
        lines = [f"{m.source_key}: {'; '.join(m.reasons)}" for m in blocking]
        note, commands = _infeasible_remedy(cfg, mappings, opts)
        # The first line, which the default screen shows, names the tables; the reasons follow (--verbose).
        named = f"{_n(len(blocking), 'table')} cannot be replicated: {listed([m.source_key for m in blocking], 5)}"
        checks.add("fail", "mapping", named + "\n" + summary + "\n" + listed_lines(lines, 10, "tables"), note,
                   commands=commands, code="infeasible")
        if nothing:
            return None
        # F39: the other tables are still checked (the infeasible ones cannot be replicated, so every
        # check below leaves them out), and they are reported once, here. Neither the exclusions nor
        # the catalogs are kept: the replicator keeps the catalogs the last init cached.
        _check_the_rest(cfg, services, db, dsql, cdc, dsql_catalog, target, mappings, checks, options, opts,
                        facts, pending, first=first, frozen=frozen, progress=progress, found=found, steps=steps)
        return None
    if kept:
        mappings = exclude_at_init(mappings, [m.source_key for m in kept])
        summary = _summary(table_counts(mappings))
    found.counts = dict(table_counts(mappings))
    checks.add("ok", "mapping", summary + (" (infeasible tables are excluded)" if others else ""))
    if kept:
        lines = [f"{m.source_key}: {'; '.join(m.reasons)}" for m in kept]
        them, they = ("it", "it") if len(kept) == 1 else ("them", "they")
        checks.add("warn", "mapping", f"{_n(len(kept), 'table')} excluded at init (--exclude-unsupported-tables): the "
                   f"replicator leaves {them} out and a rollback loses {'its' if len(kept) == 1 else 'their'} "
                   f"changes; later inits keep {them} out while {they} cannot be replicated\n"
                   + listed_lines(lines, 10, "tables"))
    back = sorted(k for k in recorded if k in mappings.tables and mappings.tables[k].replicable)
    if back:
        if first:
            checks.add("info", "mapping", f"{_n(len(back), 'table')} excluded at init can be replicated now and "
                       f"{_be(len(back), 'is', 'are')} no "
                       f"longer excluded: {listed(back, 10)}")
        else:
            checks.add("info", "mapping", f"{_n(len(back), 'table')} excluded at init can be replicated now and "
                       f"{_be(len(back), 'is', 'are')} no "
                       f"longer excluded: {listed(back, 10)}",
                       f"they missed the changes since replication started: {'restart' if running else 'start'} "
                       "replication, then copy them",
                       commands=(dfr("start"), dfr("admin", "resync", "--tables", ",".join(back))))
    added = sorted(m.source_key for m in kept if m.source_key not in recorded)
    if added and running:
        checks.add("info", "mapping", f"{_n(len(added), 'table')} newly excluded at init; the running replicator "
                   f"reads that record only when it starts: {listed(added, 10)}", "restart it",
                   commands=(dfr("start"),))

    def persist() -> None:
        _record_exclusions(db, recorded, kept)       # here: the checks before end their reads with a rollback
        save_catalog(db, dsql_catalog)
        save_catalog(db, target)
        db.commit()

    if found.phases is not None:
        store = persist
        changes = [Change(found.host, "cache the catalogs", verbose=True)]
        if sorted(m.source_key for m in kept) != sorted(recorded):
            names = tuple(sorted(m.source_key for m in kept))
            changes.insert(0, Change(found.host, "record the tables excluded at init", names) if names
                           else Change(found.host, "clear the record of the tables excluded at init",
                                       tuple(sorted(recorded))))

        def persist() -> None:                       # the check phase: the apply phase records them
            db.rollback()
            _later(found.phases, checks, _RECORDS, "mapping", store, changes=changes,
                   written="recorded the exclusions and cached the catalogs" if len(changes) > 1
                   else "cached the catalogs")

    _check_the_rest(cfg, services, db, dsql, cdc, dsql_catalog, target, mappings, checks, options, opts, facts,
                    pending, first=first, frozen=frozen, progress=progress, found=found, steps=steps, persist=persist)
    return mappings


def _check_the_rest(cfg: ReplicatorConfig, services: Services, db: TargetDb, dsql: Optional[TargetDb],
                    cdc: Optional[CdcStreamInfo], dsql_catalog: CatalogSnapshot, target: CatalogSnapshot,
                    mappings: MappingSet, checks: Checklist,
                    options: InitOptions, opts: init_checks.CheckOptions, facts: Optional[ServerFacts],
                    pending: _Pending, *, first: bool, frozen: bool, progress: Optional[TextIO], found: _Found,
                    steps: Optional[_Steps], persist: Optional[Callable[[], None]] = None) -> None:
    """The checks of the tables that can be replicated: what a rollback loses, the notes, the timestamps,
    the shape, the replicator's privileges, the triggers and the baseline. ``persist``: records the
    exclusions and caches the catalogs, before the checks that connect again (None: nothing is kept;
    in the check phase it puts them in the apply phase)."""
    phases = found.phases
    _lost_on_rollback(mappings, checks, opts, cfg.target.existing)
    # Fewer fractional digits are reported once, for every table, by the timestamps check below; the
    # columns a rollback loses by the item above. Excluded and infeasible tables are reported above.
    notes = [(m, [w for w in m.warnings if NARROWER_TIME not in w and not _unreplicated_warning(w)])
             for m in mappings.tables.values()
             if m.classification not in (Classification.EXCLUDED, Classification.INFEASIBLE)
             or (persist is not None and m.classification is Classification.INFEASIBLE)]
    noted = [(m, w) for m, w in notes if w]
    for mapping, warnings in noted[:5]:
        # The first warning, and how many (the hands-on re-test, P-10 (8)), one that columns share
        # once, as dfr status --tables --verbose shows it (derive.merged_notes; the review's F9),
        # counted in status --verbose's noun (re-test batch 7). No GLUE: the detail goes into --json too.
        merged = merged_notes(warnings)
        many = f" ({len(merged)} warnings)" if len(merged) > 1 else ""
        checks.add("info", "mapping", f"{mapping.source_key}{many}: {merged[0]}")
    if len(noted) > 5:
        # Counted, with no command (re-test P-20): before init nothing lists them (dfr status
        # --tables needs _dfr_meta), and listing every one could be hundreds of lines.
        checks.add("info", "mapping", f"… {_n(len(noted) - 5, 'more table')} with warnings", verbose=True)
    init_checks.fractional_seconds(cfg, mappings, dsql_catalog.tables, checks, opts)
    replicated = [(m.target_schema, m.target_table) for m in mappings.tables.values() if m.replicable]
    init_checks.mapping_shape(cfg, mappings, checks, facts.lower_case_table_names if facts else None,
                              estimated_rows(db, replicated))
    if persist is not None:
        persist()
    else:
        db.rollback()
    run_step = steps.run if steps is not None else _plain
    if phases is not None and (not phases.meta_ready or phases.meta_later):
        # _dfr_meta is created, migrated or granted first: the replicator's account's part on it
        # after that.
        run_step("account", _check_run_privileges, cfg, services, db, mappings, checks, pending, opts,
                 part="tables")
        _later(phases, checks, _CHECKS, "account",
               lambda: _check_run_privileges(cfg, services, db, mappings, checks, pending, opts, part="meta"))
    else:
        run_step("account", _check_run_privileges, cfg, services, db, mappings, checks, pending, opts)
    run_step("triggers", _check_triggers, cfg, db, mappings, target, checks, pending, facts, frozen=frozen,
             dsql_catalog=dsql_catalog if phases is not None else None,
             exists=phases is None or phases.meta_version > 0)
    if cfg.target.existing and found.first_init and not frozen:
        # A database that exists now, before its first init: what is on it from outside (NC-37, NC-60).
        run_step("foreign keys", _existing_fk_children, cfg, db, replicated, checks, opts, found)
        if cfg.baseline.mode == "snapshot":
            run_step("target rows", _existing_rows, cfg, db, replicated, checks, opts)

    if not first:
        checks.add("info", "baseline", "replication has started; the baseline was checked by the first init")
        return
    found.baseline.update(mode=cfg.baseline.mode, start=cfg.baseline.start,
                          cutover_at=cfg.baseline.cutover_at.isoformat() if cfg.baseline.cutover_at else None,
                          migration=options.forward_cdc_stopped or any(
                              c.label == "migration" and c.state == "ok" for c in checks.items))
    _check_cutover(cfg, cdc, checks, options, found.kinesis)
    if cfg.baseline.mode == "snapshot":
        checks.add("info", "baseline", "snapshot mode: the tables are loaded from DSQL once replication is on "
                   "(the resync runs while replication is on)")
        return
    if phases is not None and not phases.counts:
        _counts_not_counted(cfg, db, checks, options, opts, found.baseline, phases)
        return
    if dsql is None:
        return
    _say(progress, f"counting rows ({_n(sum(1 for m in mappings.tables.values() if m.replicable), 'table')})…")
    run_step("baseline", _check_row_counts, cfg, db, dsql, dsql_catalog, mappings, checks, options, opts,
             found.baseline, phases=phases)


def _existing_fk_children(cfg: ReplicatorConfig, db: TargetDb, replicated: Sequence[tuple[str, str]],
                          checks: Checklist, opts: init_checks.CheckOptions, found: _Found) -> None:
    children = foreign_key_children(db, replicated)
    db.rollback()
    found.fk_children = sorted({fk.child for fk in children})
    init_checks.existing_fk_children(cfg, children, checks, opts)


def _existing_rows(cfg: ReplicatorConfig, db: TargetDb, replicated: Sequence[tuple[str, str]], checks: Checklist,
                   opts: init_checks.CheckOptions) -> None:
    holding = tables_with_rows(db, replicated)
    db.rollback()
    init_checks.existing_rows(cfg, [f"{schema}.{table}" for schema, table in holding], len(set(replicated)), checks,
                              opts)


def _counts_not_counted(cfg: ReplicatorConfig, db: TargetDb, checks: Checklist, options: InitOptions,
                        opts: init_checks.CheckOptions, baseline: dict[str, Any], phases: _Phases) -> None:
    """``counts=False``: the row counts the check phase showed moments ago (init after its question)
    are judged and recorded again as counted; without them, a note (start's check child, a prepared
    target: the first init's counts are the gate, D47)."""
    counted = phases.counted or {}
    if counted.get("tables") is None:
        checks.add("info", "baseline", "the row counts are not counted here: init counts them before it records "
                   "its pass (the first init's counts are the gate)")
        return
    differ = [(str(d["table"]), int(d["dsql"]), int(d["target"])) for d in counted.get("differ") or ()]
    _judge_counts(cfg, db, int(counted["tables"]), differ, checks, options, opts, baseline, phases)


def _plain(label: str, step: Callable[..., T], *args: Any, **kwargs: Any) -> tuple[bool, Optional[T]]:
    return True, step(*args, **kwargs)


def _unreplicated_warning(warning: str) -> bool:
    """derive's warning for a DSQL column the target does not have: init reports those as one item."""
    return warning.startswith("DSQL column ") and "has no target column and is not replicated" in warning


def _lost_on_rollback(mappings: MappingSet, checks: Checklist, opts: init_checks.CheckOptions,
                      existing: Optional[str] = None) -> None:
    """What a rollback loses needs a look, each with what keeps it and what accepts it: a DSQL column
    the target does not have, a new DSQL table the target does not have. Each remedy is a → block
    of its own (Check.alternatives, S13), as admin mapping refresh gives them: a note that pointed
    into one list by position ("the first three; ... the last two") made the reader count. A DSQL
    column whose target column is generated is computed there: a note, with --verbose (D39). On a
    database others use (``existing``) its owner adds what is missing: no write shell on it, the
    mapping and the copy stay dfr's (NC-40, F-6)."""
    shell = () if existing else (dfr("shell", "target", "--write"),)
    columns = [(key, name) for key, m in sorted(mappings.tables.items()) if m.replicable
               for name in m.unreplicated_source_columns]
    if columns:
        names = [f"{key}.{name}" for key, name in columns]
        tables = sorted({key for key, _ in columns})
        many = len(columns) > 1
        copied = f"map and copy the {'tables' if len(tables) > 1 else 'table'}"
        checks.add("warn", "mapping",
                   f"{_listed_names(names)}: {'DSQL columns' if many else 'a DSQL column'} the target does not have; a "
                   f"rollback loses {'their' if many else 'its'} values",
                   (f"to keep {'their' if many else 'its'} values, {existing}'s owner adds {'them' if many else 'it'} "
                    f"on {existing}; then {copied}") if existing else
                   (f"to keep {'their' if many else 'its'} values, add {'them' if many else 'it'} on the target, "
                    f"then {copied}"),
                   commands=(*shell, dfr("admin", "mapping", "refresh"), _resync(tables)),
                   code="columns_not_replicated",
                   alternatives=((f"or leave {'them' if many else 'it'} out on purpose",
                                  (config_set(*(f"mapping.exclude_columns.{key}+={name}" for key, name in columns)),
                                   opts.again())),))
    new = sorted(key for key, m in mappings.tables.items() if m.classification is Classification.UNMAPPED_NEW)
    if new:
        many = len(new) > 1
        checks.add("warn", "mapping",
                   f"{_listed_names(new)}: {'new DSQL tables' if many else 'a new DSQL table'} the target does not "
                   f"have; a rollback loses {'their' if many else 'its'} rows",
                   (f"to keep {'their' if many else 'its'} rows, {existing}'s owner creates {'them' if many else 'it'} "
                    f"on {existing}; then map and copy {'them' if many else 'it'}") if existing else
                   (f"to keep {'their' if many else 'its'} rows, create {'them' if many else 'it'} on the target, "
                    f"then map and copy {'them' if many else 'it'}"),
                   commands=(*shell, dfr("admin", "mapping", "refresh"), _resync(new)),
                   code="new_tables",
                   alternatives=((f"or leave {'them' if many else 'it'} out on purpose",
                                  (config_set(*(f"mapping.exclude_tables+={key}" for key in new)), opts.again())),))
    computed = [f"{key}.{name}" for key, m in sorted(mappings.tables.items()) if m.replicable
                for name in m.computed_source_columns]
    if computed:
        checks.add("info", "mapping", f"{_listed_names(computed)}: computed on the target", verbose=True)


def _listed_names(names: Sequence[str]) -> str:
    return listed(list(names), 10)


def _resync(tables: Sequence[str]) -> Command:
    return dfr("admin", "resync", "--tables", ",".join(tables)) if len(tables) <= 20 else RESYNC_ALL


def _summary(found: Any) -> str:
    """The mapping item's counts in status's words (``tables_text``: ``7 replicated (6 with
    warnings) · 29 excluded``; G06-check-before-init-verbose)."""
    return tables_text(found)


def _record_exclusions(db: TargetDb, recorded: tuple[str, ...], kept: list[Any]) -> None:
    """Store the tables excluded at init (``EXCLUDED_AT_INIT_KEY``) when they changed: the
    replicator reads them when it starts. Committed with the catalogs that follow."""
    if sorted(m.source_key for m in kept) == sorted(recorded):
        return
    put_status(db, EXCLUDED_AT_INIT_KEY, json.dumps({
        "accepted_at": _now(), "tables": {m.source_key: "; ".join(m.reasons) for m in kept}}))


def _no_table_on_target(mappings: Any) -> bool:
    """Not one of the DSQL tables (excluded ones aside) was found on the target."""
    tables = [m for m in mappings.tables.values() if m.classification is not Classification.EXCLUDED]
    return bool(tables) and all(not m.replicable and not m.target_table for m in tables)


def _infeasible_remedy(cfg: ReplicatorConfig, mappings: Any,
                       opts: init_checks.CheckOptions) -> tuple[str, tuple[Command, ...]]:
    """What to do about infeasible tables. When not one DSQL table was found on the target, the
    connection points at the wrong place (on PostgreSQL usually target.database, which defaults to
    postgres and connects fine), and excluding every table would replicate nothing. Else the words
    and the one rerun command; the reasons are the item's --verbose lines, and the words say so:
    dfr start's refusal has no More: line (re-test P-20: dfr status --tables cannot answer before
    init)."""
    if _no_table_on_target(mappings) and cfg.target.existing:
        existing = cfg.target.existing
        if cfg.target.engine == "aurora-postgresql":
            return (f"None of the DSQL tables is on the target: check that target.database (now "
                    f"{cfg.target.database}) holds the tables and that target.host is {existing}'s writer endpoint, "
                    "then check again", (config_show("target.database"), config_show("target.host"), opts.again()))
        return (f"None of the DSQL tables is on the target: check that target.host is {existing}'s writer endpoint "
                "and that the tables exist there (dfr creates no table), then check again",
                (config_show("target.host"), opts.again()))
    if _no_table_on_target(mappings):
        if cfg.target.engine == "aurora-postgresql":
            return (f"None of the DSQL tables is on the target: check that target.database (now "
                    f"{cfg.target.database}) is the database that holds the tables and that target.host is the "
                    "clone's writer endpoint, then check again",
                    (config_show("target.database"), config_show("target.host"), opts.again()))
        return ("None of the DSQL tables is on the target: check that target.host is the clone's writer endpoint, "
                "then check again", (config_show("target.host"), opts.again()))
    return ("fix the target tables (--verbose says why), add them to mapping.exclude_tables, or leave them out "
            "at init",
            (opts.again("--exclude-unsupported-tables"),))


def _check_migration(cfg: ReplicatorConfig, checks: Checklist, options: InitOptions) -> None:
    """The first init needs the migration confirmed complete (2-4-3): the option, or a yes in a
    terminal (init's question, ``migration_at_question``: the check phase only says it is asked).
    On a database that exists now (target.existing) the confirmation names it: the database's
    identifier typed at the question, or both options without a terminal (NC-35, NC-36)."""
    existing = cfg.target.existing
    target = cfg.target.place(region=True)      # as the question names it, with its Region
    if existing:
        if options.migration_at_question:
            checks.add("info", "migration", f"init asks for {existing}'s name before it changes anything",
                       verbose=True)
        elif options.forward_cdc_stopped and options.confirm_target == existing:
            checks.add("ok", "migration", f"complete ({CONFIRM} {CONFIRM_TARGET} {existing})")
        elif options.ask_migration_complete is not None and options.ask_migration_complete(target):
            checks.add("ok", "migration", f"complete, and the changes on {existing} confirmed")
        else:
            checks.add("fail", "migration", f"not confirmed complete, and the changes on {existing} not confirmed",
                       f"finish the migration first: nothing replicates from {existing} into DSQL, and nothing but "
                       "the replicator writes to the replicated tables on it; then confirm it by name",
                       commands=(_confirm_command(options, existing),), code=MIGRATION_NOT_CONFIRMED)
        return
    if options.forward_cdc_stopped:
        checks.add("ok", "migration", "complete (--confirm-migration-complete)")
    elif options.migration_at_question:
        checks.add("info", "migration", "init asks whether it has finished before it changes anything",
                   verbose=True)
    elif options.ask_migration_complete is not None and options.ask_migration_complete(target):
        checks.add("ok", "migration", "complete (confirmed)")
    else:
        checks.add("fail", "migration", "not confirmed complete",
                   "finish the migration first: the application no longer writes to Aurora, and the migration's "
                   "replication into DSQL has applied its last change and is stopped (while it runs, "
                   "the two directions undo each other's changes); then confirm it",
                   commands=(_confirm_command(options),), code=MIGRATION_NOT_CONFIRMED)


def _confirm_command(options: InitOptions, existing: Optional[str] = None) -> Command:
    """init again with --confirm-migration-complete first (it still asks before it changes
    anything); start's children name dfr start, which asks the migration in a terminal.
    ``existing``: with --confirm-target <id> too (NC-36)."""
    words = options.rerun()
    if options.again == "start":
        return dfr(*words)
    if existing:
        named = () if CONFIRM_TARGET in words else (CONFIRM_TARGET, existing)
        rest = tuple(word for word in words[1:] if word != CONFIRM)
        return dfr(words[0], CONFIRM, *named, *rest)
    return dfr(words[0], CONFIRM, *words[1:])


def confirm_target_refusal(cfg: ReplicatorConfig, value: Optional[str]) -> Optional[ConfigError]:
    """--confirm-target outside target.existing, or not its identifier: refused, exit 2 (NC-36,
    NC-62). None when it is not given or names the database."""
    if value is None:
        return None
    existing = getattr(cfg.target, "existing", None)
    if not existing:
        return ConfigError(f"{CONFIRM_TARGET} is for target.existing",
                           action=f"leave {CONFIRM_TARGET} out: the target is not a database that exists now")
    if value != existing:
        return ConfigError(f"{CONFIRM_TARGET} is {value}, but the target is {existing}",
                           action=f"give the database's identifier as target.existing holds it: {CONFIRM_TARGET} "
                                  f"{existing}")
    return None


def _check_cutover(cfg: ReplicatorConfig, cdc: Optional[CdcStreamInfo], checks: Checklist,
                   options: InitOptions, kinesis: Optional[KinesisStreamInfo] = None) -> None:
    """The cut over time against the clocks it is read by: later than this host's clock plus the
    start margin, or (declared) before the Kinesis stream was created (``retention.cutover_doubt``;
    the 2026-12-09 CLI benchmark, rank 4); then the CDC stream created after it."""
    cutover = cfg.baseline.cutover_at
    if cutover is not None and cfg.baseline.start == "at-timestamp":
        doubt = cutover_doubt(cutover, stream_created_at=kinesis.created_at if kinesis is not None else None,
                              now=datetime.now(timezone.utc), declared=cfg.baseline.mode == "declared")
        if doubt is not None:
            older = doubt.code == retention.BEFORE_STREAM
            set_it, wrong, older_text = cutover_remedies(cfg)
            checks.add("fail" if options.strict else "warn", "baseline", doubt.text,
                       wrong if older else set_it,
                       commands=(cutover_command(), options.check_options().again()),
                       code=doubt.code, alternatives=((older_text, (RESYNC_ALL,)),) if older else ())
            if older:
                return              # the CDC stream came after the Kinesis stream: its item would say less
    if cfg.baseline.mode != "declared" or cutover is None or cdc is None or cdc.created_at is None:
        return
    if cdc.created_at > cutover:
        checks.add("fail" if options.strict else "warn", "baseline",
                   f"the CDC stream was created at {_utc(cdc.created_at)}, after the cut over "
                   f"({_utc(cutover)}): changes in between are not captured",
                   "which tables those changes touched is not known; once replication is on, load every table "
                   "again",
                   commands=(RESYNC_ALL,))


def _check_row_counts(cfg: ReplicatorConfig, db: TargetDb, dsql: TargetDb, dsql_catalog: CatalogSnapshot,
                      mappings: Any, checks: Checklist, options: InitOptions,
                      opts: Optional[init_checks.CheckOptions] = None, baseline: Optional[dict[str, Any]] = None,
                      *, phases: Optional[_Phases] = None) -> None:
    """``declared`` baseline: the target must have as many rows as DSQL in every table (12-8). The
    counts are read in the check phase; what they found is recorded (``BASELINE_KEY``) by the apply
    phase."""
    opts = opts or options.check_options()
    baseline = {} if baseline is None else baseline
    differ: list[tuple[str, int, int]] = []         # (table, DSQL rows, target rows)
    counted = 0
    for key, mapping in sorted(mappings.tables.items()):
        if not mapping.replicable or key not in dsql_catalog.tables:
            continue
        try:
            source = count_rows(dsql, dsql_catalog.tables[key])
        except Exception as exc:  # noqa: BLE001
            dsql.rollback()
            checks.add("fail", "baseline", f"cannot count {key} in DSQL: {str(exc).strip()[:200]}",
                       "check the DSQL connection, then check again", commands=(opts.again(),))
            return
        target = target_rows.count(db, mapping)
        db.rollback()
        counted += 1
        if source != target:
            differ.append((key, source, target))
    _judge_counts(cfg, db, counted, differ, checks, options, opts, baseline, phases)


def _judge_counts(cfg: ReplicatorConfig, db: TargetDb, counted: int, differ: list[tuple[str, int, int]],
                  checks: Checklist, options: InitOptions, opts: init_checks.CheckOptions, baseline: dict[str, Any],
                  phases: Optional[_Phases]) -> None:
    """The verdict on the counts, and their record when they pass or are accepted."""
    baseline.update(tables=counted, differ=[{"table": k, "dsql": s, "target": t} for k, s, t in differ],
                    accepted=bool(differ) and options.accept_baseline_mismatch)

    def record(accepted: list[str]) -> Callable[[], None]:
        def write() -> None:
            put_status(db, BASELINE_KEY, json.dumps({"checked_at": _now(), "tables": counted,
                                                     "accepted_mismatch": accepted}))
            db.commit()
        return write

    if not differ:
        _later(phases, checks, _RECORDS, "baseline", record([]), written="recorded the row counts")
        checks.add("ok", "baseline", f"row counts match in {_n(counted, 'table')}")
        return
    listing = listed_lines(_count_lines(differ), BASELINE_LISTED)
    if options.accept_baseline_mismatch:
        _later(phases, checks, _RECORDS, "baseline", record([key for key, _, _ in differ]),
               written="recorded the row counts")
        checks.add("warn", "baseline", f"{_n(len(differ), 'table')} {_be(len(differ), 'differs', 'differ')}, "
                   "accepted (--accept-row-count-mismatch); "
                   "the trust report lists them as baseline not verified\n" + listing)
        return
    # Not "reload them" first: on the cut over day the application already writes to DSQL, so a
    # reloaded table differs again by the next init, while nothing replicates. The replicator reads
    # those writes from cutover_at, and verification and rollback check every table row by row
    # anyway; counts say nothing about updated rows, so the line does not promise more. The sign
    # tells the two cases apart, mostly: writes since the cut over add rows to DSQL (a small "+"), a
    # clone from another moment leaves the target with more rows or far fewer (C13).
    tables = [key for key, _, _ in differ]
    accept = opts.again("--accept-row-count-mismatch")
    if all(_written_since(source, target) for _, source, target in differ):
        since = (f"cutover_at {_utc(cfg.baseline.cutover_at)}" if cfg.baseline.cutover_at is not None
                 else "baseline.cutover_at not set")
        differs = _be(len(differ), "differs", "differ")
        checks.add("fail", "baseline", f"{len(differ)} of {_n(counted, 'table')} {differs}, each by a few rows "
                   "more in DSQL: "
                   f"likely the application's writes since the cut over ({since}). Counts do not show updated "
                   "rows: the first verification compares every row\n" + listing,
                   "accept the counts (verification compares every row later)", commands=(accept,),
                   code="baseline_mismatch")
        return
    existing = cfg.target.existing
    if existing:
        checks.add("fail", "baseline", f"{len(differ)} of {_n(counted, 'table')} "
                   f"{_be(len(differ), 'differs', 'differ')}, and not only by a few rows more in DSQL: {existing} "
                   "probably did not hold what DSQL held at cutover_at\n" + listing,
                   f"check baseline.cutover_at; if {existing} was written after it, use baseline.mode snapshot (the "
                   "first load replaces its rows)", commands=(cutover_command(), opts.again()),
                   code="baseline_mismatch")
        return
    checks.add("fail", "baseline", f"{len(differ)} of {_n(counted, 'table')} {_be(len(differ), 'differs', 'differ')}"
               ", and not only by a few rows more in "
               "DSQL: the clone is probably not from the cut over\n" + listing,
               "make the clone again from the cut over, then check again; if DSQL holds the right data instead, "
               "accept the counts, then load those tables once replication is on",
               commands=(accept, _resync(tables)), code="baseline_mismatch")


BASELINE_LISTED = 30


def _written_since(source: int, target: int) -> bool:
    """DSQL has a few more rows: what the application can write between the cut over and init."""
    return source > target and source - target <= max(100, source // 20)


def _count_lines(differ: list[tuple[str, int, int]]) -> list[str]:
    """``app.orders  DSQL 1,234  target 1,233  (+1)``, aligned."""
    width = max(len(key) for key, _, _ in differ)
    numbers = max(len(f"{n:,}") for _, a, b in differ for n in (a, b))
    return [f"{key:<{width}}  DSQL {source:>{numbers},}  target {target:>{numbers},}  ({source - target:+,})"
            for key, source, target in differ]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ----------------------------------------------------------------------------- _dfr_meta and identities


def _check_state_store(db: TargetDb, checks: Checklist, options: Optional[init_checks.CheckOptions] = None, *,
                       phases: Optional[_Phases] = None, host: str = "") -> tuple[bool, Optional[lease.LeaseState]]:
    """Create or migrate ``_dfr_meta``: at once without ``phases``; in the check phase, the change
    the apply phase makes (with the migration lock, S14). Never migrates while a replicator is
    running (7-14). Returns whether the state store can be used, and the lease as init found it
    (None when ``_dfr_meta`` did not exist yet)."""
    options = options or init_checks.CheckOptions()
    current = schema.schema_version(db)
    db.rollback()
    try:
        migrations = schema.pending_migrations(current)
    except ReplicatorError as err:
        checks.add_error("_dfr_meta", err, code="state_store")
        return False, None

    state: Optional[lease.LeaseState] = None
    if current > 0:
        state = lease.read_state(db)
        db.rollback()

    if migrations and state is not None and state.held:
        checks.add("fail", "_dfr_meta", f"schema version {current} needs migrating to {schema.latest_version()}",
                   f"init does not migrate under the running replicator ({state.owner_id}): stop it, check again, "
                   "then start it", commands=(dfr("stop"), options.again(), dfr("start")), code="state_store")
        return False, state
    if phases is not None:
        phases.meta_version = current
        phases.meta_ready = current > 0 and not migrations
    if migrations:
        def migrate() -> None:
            result = schema.migrate(db)
            verb = "created at" if result.before == 0 else f"migrated from {result.before} to"
            checks.add("ok", "_dfr_meta", f"{verb} schema version {result.after}")

        text = schema.change_text(current) or ""
        done = (f"created {META_SCHEMA} (schema version {schema.latest_version()})" if current == 0
                else f"migrated {META_SCHEMA} from {current} to {schema.latest_version()}")
        _later(phases, checks, _META, "_dfr_meta", migrate, changes=(Change(host, text),), written=done)
    else:
        checks.add("ok", "_dfr_meta", f"up to date (schema version {current})")

    if state is not None and state.frozen_at is not None:
        # The verdict says it: the target belongs to the application now.
        checks.add("info", "replication", lease.frozen_error(state).why or "frozen by rollback")
    elif state is not None and state.held:
        age = state.seconds_since_heartbeat or 0.0
        checks.add("info", "replication", f"running as {state.owner_id} (heartbeat {age:.0f}s ago)")
    else:
        checks.add("info", "replication", "not running")
    return True, state


def _check_identity(cfg: ReplicatorConfig, db: TargetDb, kinesis: Optional[KinesisStreamInfo], checks: Checklist,
                    options: Optional[init_checks.CheckOptions] = None, *, phases: Optional[_Phases] = None,
                    host: str = "", exists: bool = True) -> None:
    """The streams this ``_dfr_meta`` was set up with: recorded when none are (by the apply phase,
    with ``phases``), else compared."""
    if kinesis is None:
        checks.add("info", "stream ids", "not checked: the Kinesis stream could not be read")
        return
    if cfg.source.cdc_stream_id is None:
        checks.add("info", "stream ids", "not checked: the CDC stream was not found")
        return
    expected = stream_identity.expected_identity(cfg, kinesis)
    stored = stream_identity.read_identity(db) if exists else None
    db.rollback()
    if stored is None:
        def record() -> None:
            stream_identity.record_identity(db, expected)
            checks.add("ok", "stream ids", "recorded")

        _later(phases, checks, _RECORDS, "stream ids", record,
               changes=(Change(host, "record the stream identity"),), written="recorded the stream identity")
        return
    # existing= only on target.existing: another deployment's _dfr_meta, without the reset (NC-61).
    error = (stream_identity.mismatch_error(stored, expected, existing=cfg.target.existing)
             if cfg.target.existing else stream_identity.mismatch_error(stored, expected))
    if error is None:
        checks.add("ok", "stream ids", "matches the recorded streams")
    else:
        other = error.what.startswith("this _dfr_meta belongs to")
        code = (OTHER_SETUP_EXISTING if cfg.target.existing else "other_setup") if other else "stream_replaced"
        checks.add_error("stream ids", error, code=code)


def _first_init_target(cfg: ReplicatorConfig, server: target_identity.ServerIdentity, found: _Found,
                       checks: Checklist) -> None:
    """The first init: target.host reaches the clone dfr setup clone made, when the value came from
    its drop-in; a value typed by hand needs a look (D5). Not Aurora: nothing to say."""
    from_clone = _origin_drop_in(found.loaded, "target.host") == CLONE_DROP_IN
    check = target_identity.first_init_check(cfg, server, host_from_clone=from_clone)
    if check is None:
        return
    show = (config_show("target.host"),)
    if check.mark == "ok":
        found.made_by_clone = check.code == "target_clone"
        checks.add("ok", "target", check.text)
    elif check.mark == "fail":
        checks.add("fail", "target", check.text, "check where target.host points and where that value comes from",
                   commands=show, code=check.code)
    else:
        checks.add("warn", "target", check.text, "to see the value and where it comes from", commands=show,
                   code=check.code)
