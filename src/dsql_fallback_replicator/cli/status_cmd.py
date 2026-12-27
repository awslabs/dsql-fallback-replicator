# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``status``: is it safe to roll back now, and if not, why and what to do
(requirements 8-12-1, 14-6, 21-1~10; design §3.12, §9).

``status`` reads ``_dfr_meta`` only, so it works while the replicator is down, which is exactly
when it matters. Sources:

- ``status_cache('run')``: the document the replicator writes every 60 seconds (design §9.1);
- ``lease``: whether the replicator is alive (heartbeat younger than the TTL) and whether rollback
  froze replication;
- live counts of small tables: holds, pending dead letters, the transaction ledger;
- ``checkpoint`` and ``stream_identity``: the time left before unapplied changes expire,
  computed now, so it shrinks visibly while replication is off (§3.12); the checkpoint rows
  also bring the cached per-shard lag up to date (shards caught up or closed since);
- the reload records, read now (D44): which replicated tables are verified since their last
  reload and the last checkpoint reset, the newest resync, and an unfreeze after a rollback;
- the target's identity (D5): the cluster the first init recorded against the one ``target.host``
  reaches now, as the rollback compares them (``target.identity``), read now with SQL only;
- the local sentinel file of this host (8-11), with its line: the time of the last fatal exit
  and its error; the service's systemd unit and the replicator's last line in the activity log,
  for what to do when replication is down;
- when the target does not answer, the copy of the replicator's last document in the state
  directory.

The verdict comes from the same rules the replicator uses (``supervisor/health.py``). Exit codes:
READY 0, DEGRADED 1, BROKEN 2, FROZEN 4, status unavailable 3 (21-7).

By default the screen is the 2026-12-18 redesign's skeleton (G07): line 1 is the verdict word and
one state (``state_forms``), then a ``✗`` row for each problem line 1 does not say and a ``!`` row
for a command in progress elsewhere, then one ``next:`` with one command (``_next``): no codes, no
notes, no More line. ``--verbose`` adds the figure rows (a ``Reasons`` row with every code first)
and the lists, with next: last; ``--json`` has everything and is unchanged. Status is a view: its
activity record keeps its line 1 only, and no status screen prints ``details:``.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, TextIO, Union

from .. import __version__, activity, eta, host_state, systemd
from ..config.digest import all_digests, changed as changed_sections
from ..config.layers import drop_in_dir
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError, TargetUnavailable
from ..exit_codes import StatusExitCode
from ..mapping.derive import merged_notes
from ..meta import checkpoint, cutback_log, dlq, hold, ledger, lease, operation, run_mapping, schema, stream_identity
from ..meta.trust import VERIFY_CURRENT
from ..redact import redact
from ..runnable import HOST_CONFIG, Command, dfr, logs_command, shown
from ..sentinel import state_dir
from ..startup import tables_text
from ..services import Services
from ..supervisor import canary as canary_mod
from ..supervisor.catalog_refresh import EXCLUDED_AT_INIT, excluded_on_purpose
from ..source.retention import Retention, ShardHeadroom, ShardProgress, stream_floor, stream_headroom
from ..supervisor.health import (
    ACTIONS,
    STOPPED_WITH_EXIT,
    action_for,
    Assessment,
    commands_for,
    Reason,
    Thresholds,
    Verdict,
    canary_waits_in_backlog,
    current_shard_lags,
    evaluate,
    stays_stopped,
    stopped_at,
    tables_left,
    tables_waiting,
)
from ..supervisor.jobs import STATUS_KEY, reloads, status_copy_path
from ..target import identity as target_identity
from ..target.credentials import (HOST_CREDENTIALS, ORIGIN_SUBJECT, SECRETS_MANAGER, CachingResolver,
                                  CredentialResolver)
from ..target.db import TargetDb, as_utc
from . import prompt
from .output import (
    GLUE,
    Role,
    blocker_row,
    cells,
    count,
    format_duration,
    format_error,
    glued,
    look_row,
    marked,
    next_block,
    over_cap,
    padded,
    paint,
    quiet,
    status_line,
    title_lines,
    total as total_text,
    unglued,
    when,
    wrap,
)
from .report import error_json, json_header

STATUS_SCHEMA_VERSION = 1
MAX_REASONS = 5             # the ✗ rows of the default screen at most
WIDTH = 76                  # every line of the screen (S27)
SCREEN_LINES = 30           # status without --verbose reads on one screen (21-4)
UNAVAILABLE = "UNAVAILABLE"

# Under the oldest holds in --verbose: when a hold will not clear by itself, and what to do.
# On a frozen target nothing applies or dead-letters them any more: _FROZEN_HOLDS instead.
# Remedy notes are a lowercase fragment with no final period (STYLE rule 2, X4).
_HOLD_GUIDANCE = ("one older than a few minutes with no lag is usually a value DSQL accepted twice (it lacks the "
                  "constraint, or the target's collation equates the values), or the change that frees it is a "
                  "dead letter: fix the data in DSQL or review the target constraint; after "
                  "policy.hold_timeout_seconds the hold is a dead letter (runbook, Holds); keys show 30 characters")
_FROZEN_HOLDS = ("left at the freeze, no change applies them any more: review these keys by hand before the "
                 "application relies on them (runbook, Holds); keys are cut at 30 characters")
_FROZEN = "n/a (frozen)"
RUN_DOWN = "not measured (replication down)"

# The verdict word's role (V2-02 of the 2026-12-09 visual style v2; output.ROLE_COLORS): READY ok
# (green), DEGRADED look (yellow), BROKEN fail (bold red), FROZEN fail while the rollback is not
# finished. A planned state is bold with no hue (_verdict_role): DEGRADED while tables are not
# verified yet and nothing else is wrong, or while replication is starting, FROZEN after the rollback completed; UNAVAILABLE is fail
# when the target does not answer and planned before the clone (render_not_yet).
_TINT: dict[Verdict, Role] = {Verdict.READY: "ok", Verdict.DEGRADED: "look", Verdict.BROKEN: "fail",
                              Verdict.FROZEN: "fail"}
# Said by line 1 itself when it is the only reason (``replication is starting``).
_LIFTED = ("starting", "not_verified")

# The screen's next: of each reason (the 2026-12-18 redesign, G07; conventions §3): the imperative
# phrase for the reason's first command (``health.commands_for``'s first), one line with ``next:
# [host] ``, no citation and no second step: the next screen gives that. ``health.ACTIONS`` stays
# the notes of --json and the replicator's notices. ``_step`` fills in what depends on the document,
# waits on ``dfr status --wait`` (``_WAITS``) and sends a reason no command clears to ``dfr help
# <code>``.
STEPS: dict[str, str] = {
    "frozen": "once the application is back on DSQL, read how to return",
    "cutback_unfinished": "finish the rollback before the application writes",
    "process_down": "start replication",
    "sentinel": "read the error that stopped replication",
    "stream_failed": "create a new CDC stream",
    "incomplete_tx": "see which transactions miss records",
    "dlq_threshold": "see the dead letters",
    "canary_stalled": "see what the replicator logs",
    "record_balance": "keep the errors for a bug report",
    "infeasible": "see which tables cannot be replicated and why",
    "headroom_expired": "read again from the oldest record",
    "headroom_critical": "start replication now",
    "headroom_low": "start replication soon",
    "canary_lag": "wait until replication catches up",
    "canary_writer": "decide on the shard lag while DSQL is down",
    "canary_unmeasured": "wait for the first canary",
    "shard_behind": "wait until the shard catches up",
    "columns_not_replicated": "once the columns are on the target, read both catalogs again",
    "hold": "see the holds",
    "dlq_pending": "see the dead letters",
    "unmapped_new": "once the table is on the target, read both catalogs again",
    "stream_impaired": "read what to do",
    "verify_mismatch": "read what to do",
    "not_verified": "wait until every table is compared",
    "verify_stale": "verify the tables while DSQL is up",
    "verify_failing": "compare it again to see the whole error",
    "verify_incomplete": "read what to do",
    "verify_down": "see why verification stops",
    "dry_run_overdue": "rehearse the rollback",
    "table_warnings": "see each table's warnings",
    "lww_anomaly": "see what ran on this host",
    "inactive_slots": "once the forward CDC is gone, drop the slot",
    "status_stale": "see what the replicator logs",
    "starting": "wait until every table is compared",
    "baseline_not_loaded": "load every table from DSQL",
    "resync_running": "wait until every table is compared",
    "resync_unfinished": "run the resync again",
    "resync_required": "rebuild the target from DSQL",
    "config_not_applied": "restart replication to apply the changed configuration",
    "target_changed": "see which file sets target.host",
    "target_unsure": "check where target.host points",
}
# The reasons whose next step is to wait: dfr status --wait, which a watch already is (no next:).
_WAITS = frozenset({"starting", "resync_running", "canary_lag", "shard_behind", "canary_unmeasured"})
# The goal of every wait (decision 2 of 2026-12-18): each table has a verification result, a match
# or a difference. "Compared", not "verified": a table that differs is not verified (--verbose's
# "2 of 7 tables verified", the rollback's refusal), and the wait ends on it too (the 2026-12-19
# retest, 37). The live line and line 1 say the round as "comparing tables (4 of 7 done, …)".
WAIT_LABEL = "wait until every table is compared"
WAIT = dfr("status", "--wait")
# Line 1 of a reason whose message passes 76 cells with the verdict word: the short form, and the
# message as a ✗ row under it.
_SHORT: dict[str, str] = {
    "columns_not_replicated": "a rollback would lose DSQL columns the target lacks",
    "unmapped_new": "a rollback would lose DSQL tables the target lacks",
    "verify_failing": "tables cannot be verified",
    "verify_incomplete": "tables cannot be searched for extra rows",
    "canary_writer": "the canary cannot be written to DSQL",
    "target_unsure": "cannot tell which cluster target.host reaches",
    "verify_down": "continuous verification is not running",
    "lww_anomaly": "more records than usual were skipped as older",
    "inactive_slots": "inactive replication slots retain WAL",
    "verify_stale": "a table's last verification is too old",
    "status_stale": "the replicator has not refreshed its status",
}

# --verbose's Notices row without a topic (D48): the row alone, a choice made at configure (G07);
# configure and init keep the note and the command that set one.
NO_TOPIC = "no SNS topic: nobody is told when the verdict changes"
# --json's headline with only tables not verified since their reload, or yet (``headline``, the
# 2026-12-07 output review's S6): kept word for word, as the JSON is (the screen's line 1 is G07's).
REFUSED = "a rollback refuses them until they match"
REFUSED_ONE = "a rollback refuses it until it matches"
REFUSED_ALL = "a rollback refuses the tables until they match"


@dataclass
class StatusReport:
    config_label: str
    now: datetime
    doc: dict[str, Any]
    assessment: Assessment
    retention: Optional[timedelta]
    shards: dict[str, ShardProgress]
    headroom: list[ShardHeadroom]
    details: dict[str, Any] = field(default_factory=dict)
    # The configuration's verify.enabled, for a document of the replicator's without its verify
    # block (its first): next: then still says whether continuous verification compares the
    # tables (S6).
    verify_enabled: bool = True
    # target.existing: the notes addressed to the database's owner (the screen only; NC-33).
    existing: Optional[str] = None
    # mapping.exclude_tables and include_schemas: --verbose names the rule that left a table out
    # (the screen only).
    exclude_tables: tuple[str, ...] = ()
    include_schemas: tuple[str, ...] = ()
    # When the first init passed (``meta_version.installed_at``): the watermarks are complete only
    # within verify's WATERMARK_HORIZON of it, so status says "only in rows replication never
    # wrote" only then (G07, canonical 4).
    first_init_at: Optional[datetime] = None
    # Replication was never started on this target (``_never_started``): not yet, not broken.
    never_started: bool = False

    @property
    def exit_code(self) -> int:
        return int(StatusExitCode[self.assessment.verdict.value])


# --------------------------------------------------------------------------- collection


@dataclass(frozen=True)
class Inputs:
    """Everything ``status`` reads from ``_dfr_meta``, and from this host."""

    lease: lease.LeaseState
    cache: Optional[dict[str, Any]]           # status_cache('run'), parsed
    cache_age_seconds: Optional[float]
    progress: dict[str, ShardProgress]
    kinesis_created_at: Optional[datetime]
    installed_at: Optional[datetime]
    holds: int
    hold_oldest_seconds: Optional[float]
    dlq_pending: int
    ledger: dict[str, int]
    sentinel_present: bool = False
    details: dict[str, Any] = field(default_factory=dict)
    last_dry_run_at: Optional[datetime] = None   # either kind of row (S45)
    canary: Optional[canary_mod.Live] = None     # read now, not from the cached document
    # The newest rollback apply (started, finished), read on a frozen target only: a step after the
    # freeze can have failed, and then the target is not ready for the application yet.
    last_apply: Optional[tuple[datetime, Optional[datetime]]] = None
    sentinel_detail: Optional[str] = None       # the sentinel's line, when it could be read
    # The reload records and the tables that differ, read now (``jobs.reloads``): fresher than the
    # replicator's document, there while it is down. None: not read (its document has the last ones).
    reloads: Optional[dict[str, Any]] = None
    unit: Optional[systemd.UnitState] = None    # the service's unit; None without systemd
    last_run: Optional[activity.Entry] = None   # the replicator's newest line in the activity log
    # The target's identity as the rollback judges it (``target_inputs``): state, code and text.
    # None: not read (rollback's own look reads it, as its target check).
    target: Optional[dict[str, Any]] = None
    # The commands in progress, and the rows left over (``meta/operation``; rank 2 (2) of the CLI
    # benchmark of 2026-12-09): the document's ``in_progress``, absent when there is none (D8).
    in_progress: list[operation.InProgress] = field(default_factory=list)


def sentinel_inputs(services: Services, cfg: ReplicatorConfig) -> dict[str, Any]:
    """Whether this host has the sentinel, and its line for the reason. A line that cannot be
    read (another user's file) only loses the detail."""
    sentinel = services.sentinel(cfg)
    present = sentinel.sentinel_path.exists()
    return {"sentinel_present": present, "sentinel_detail": sentinel.detail() if present else None}


def host_inputs() -> dict[str, Any]:
    """The service's unit (systemd) and the replicator's last line in the activity log: what
    process_down tells the operator to do depends on how it stopped. Neither is ever what decides
    the verdict."""
    try:
        unit = systemd.read_unit()
    except Exception:  # noqa: BLE001 - systemd's view is a hint
        unit = None
    try:
        last_run = activity.last("run")
    except Exception:  # noqa: BLE001 - so is the activity log
        last_run = None
    return {"unit": unit, "last_run": last_run}


def target_inputs(cfg: ReplicatorConfig, db: TargetDb) -> Optional[dict[str, Any]]:
    """The target's identity (D5), compared as ``rollback --apply`` compares it: the record the
    first init wrote, against the server ``target.host`` reaches now. Reads only (SELECTs, each
    ending with a rollback). None when it cannot be read: status still answers, and the rollback
    looks again before it freezes anything."""
    try:
        record = target_identity.load(db)
        db.rollback()
        if record is None:
            server = target_identity.ServerIdentity(None, (), None)    # nothing to compare with
        else:
            server = target_identity.read_server(db)
        found = target_identity.compare(record, server, host=cfg.target.host, port=cfg.target.effective_port,
                                        database=cfg.target.database)
    except Exception:  # noqa: BLE001 - an identity not read is not a reason; the rollback checks it
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            pass
        return None
    text = found.text
    place = cfg.target.place()
    if found.code == "target_same" and place != cfg.target.host:
        # The clone and its original, or the database, by name (re-test P-6): the writer instance
        # was the row's only name. A host keeps the identity's words: they fit 76.
        text = f"{place}, as the first init recorded"
    return {"state": found.state, "code": found.code, "text": text}


def collect(cfg: ReplicatorConfig, db: TargetDb, *, config_label: str, now: Optional[datetime] = None,
            sentinel_present: bool = False, sentinel_detail: Optional[str] = None,
            verbose: bool = False, unit: Optional[systemd.UnitState] = None,
            last_run: Optional[activity.Entry] = None, check_target: bool = False) -> StatusReport:
    """``check_target``: compare the target's identity too (``target_inputs``); status does, the
    rollback has its own check of it."""
    moment = now or datetime.now(timezone.utc)
    inputs = read_inputs(db, sentinel_present=sentinel_present, verbose=verbose, now=moment)
    target = target_inputs(cfg, db) if check_target else None
    return assemble(cfg, replace(inputs, sentinel_detail=sentinel_detail, unit=unit, last_run=last_run,
                                 target=target), config_label=config_label, now=moment)


def read_inputs(db: TargetDb, *, sentinel_present: bool = False, verbose: bool = False,
                now: Optional[datetime] = None) -> Inputs:
    schema.require_current(db)
    state = lease.read_state(db)
    d = db.dialect
    row = db.fetchone(f"SELECT value_json, {d.seconds_since('updated_at')} FROM {d.meta('status_cache')} "
                      "WHERE cache_key = %s", (STATUS_KEY,))
    progress = checkpoint.load_progress(db)
    identity = stream_identity.read_identity(db)
    installed = db.fetchone(f"SELECT installed_at FROM {d.meta('meta_version')} WHERE id = 1")
    holds, oldest = hold.count(db)
    ledgers = ledger.counts(db)
    pending = dlq.pending_count(db)
    details = _details(db) if verbose else {}
    last_dry_run = cutback_log.last_dry_run_at(db)
    last_apply = cutback_log.last_apply_times(db) if state.frozen_at is not None else None
    live = canary_mod.read_live(db)
    found = _reloads(db)
    db.rollback()
    in_progress = operation.read(db)            # tolerant: an older store, a server that cannot say
    cache: Optional[dict[str, Any]] = None
    if row is not None:
        value = json.loads(row[0])
        cache = value if isinstance(value, dict) and value.get("version") == 1 else None
    return Inputs(state, cache, float(row[1]) if row is not None and row[1] is not None else None, progress,
                  identity.kinesis_created_at if identity else None, as_utc(installed[0]) if installed else None,
                  holds, oldest, pending, ledgers, sentinel_present, details, last_dry_run, live, last_apply,
                  reloads=found, in_progress=in_progress)


def _reloads(db: TargetDb) -> Optional[dict[str, Any]]:
    """The reload records of the tables the replicator replicates (its published mapping); without
    one (it never held the lease), the resync and the unfreeze only. Read last: one that fails (a
    target whose records an earlier version wrote) leaves its document to say what it knew."""
    try:
        published = run_mapping.published(db)
        return reloads(db, sorted(published.fingerprints) if published is not None else None)
    except Exception:  # noqa: BLE001 - status still answers from the replicator's document
        db.rollback()
        return None


def assemble(cfg: ReplicatorConfig, inputs: Inputs, *, config_label: str, now: datetime) -> StatusReport:
    """The status document, the time left and the verdict. Pure: no I/O."""
    cached = inputs.cache or {}
    state = inputs.lease
    doc: dict[str, Any] = json.loads(json.dumps(cached))      # a copy we can change
    doc["cache"] = {"present": bool(cached), "updated_at": cached.get("updated_at"),
                    "age_seconds": inputs.cache_age_seconds}
    process = dict(doc.get("process") or {})
    alive = state.held and state.frozen_at is None
    process.update(alive=alive, lease_owner=state.owner_id,
                   heartbeat_age_seconds=state.seconds_since_heartbeat, lease_ttl_seconds=state.ttl_seconds,
                   lease_held_seconds=(now - state.acquired_at).total_seconds() if state.acquired_at else None)
    doc["process"] = process
    lag = dict(doc.get("lag") or {})
    if alive and inputs.canary is not None and lag.get("canary_enabled") and lag.get("canary_writer_ok") is not False:
        # The cached value is up to a minute old; the canary row gives a bound for now (D26).
        lag["canary_seconds"] = round(inputs.canary.lag_bound(cfg.evidence.canary_interval_seconds), 3)
        lag["canary_age_seconds"] = round(inputs.canary.age_seconds, 3)
        doc["lag"] = lag
    doc["frozen_at"] = state.frozen_at.isoformat() if state.frozen_at else None
    doc["frozen_by"] = state.frozen_by
    doc["frozen_reason"] = state.frozen_reason
    applied = inputs.last_apply
    doc["cutback"] = {"started_at": applied[0].isoformat(),
                      "finished_at": applied[1].isoformat() if applied[1] else None} if applied else None
    doc["counts"] = {**(doc.get("counts") or {}), "hold": inputs.holds,
                     "hold_oldest_seconds": inputs.hold_oldest_seconds,
                     "dlq_pending": inputs.dlq_pending, "incomplete_tx": inputs.ledger.get("incomplete", 0),
                     "open_tx": inputs.ledger.get("open", 0)}
    doc["sentinel"] = inputs.sentinel_present
    doc["sentinel_detail"] = inputs.sentinel_detail if inputs.sentinel_present else None
    doc["dry_run"] = cutback_log.dry_run_summary(inputs.last_dry_run_at, inputs.installed_at, now)
    found = inputs.reloads
    if found is not None:
        if found.get("trust") is not None:
            # Its unverified counts a match only after the last reload and reset (D44), and its
            # tables that differ are those of the records now: the verdict (verify_mismatch) and
            # --wait's end (``tables_left``) judge the same ones, not the document's, up to a minute old.
            doc["verify"] = {**(doc.get("verify") or {}), **found["trust"]}
        doc["resync"] = found.get("resync")
        doc["return_to_dsql"] = found.get("return_to_dsql")
    doc["baseline"] = {"mode": cfg.baseline.mode}
    if inputs.in_progress:
        doc["in_progress"] = [entry.as_json() for entry in inputs.in_progress]
    if inputs.target is not None:
        doc["target"] = dict(inputs.target)
    loaded = doc.get("config") if isinstance(doc.get("config"), dict) else {}
    recorded = loaded.get("digests") if isinstance(loaded.get("digests"), dict) else {}
    # What changed in the files since the replicator loaded them (D21): only one that is up runs the
    # old ones.
    doc["config"] = {**loaded, "changed": changed_sections(recorded, all_digests(cfg)) if alive and recorded else []}
    doc["notifications"] = {"sns_topic_arn": cfg.observability.sns_topic_arn}
    doc["service"] = _unit_doc(inputs.unit, now)
    if doc["service"] is not None and os.path.abspath(config_label) != HOST_CONFIG:
        # The unit runs only the service's configuration: how it stopped says nothing of a
        # rehearsal's replication (health.stopped_at, stays_stopped; _never_started).
        doc["service"]["other_config"] = True
    entry = inputs.last_run
    doc["last_run"] = ({"at": entry.at.isoformat(), "exit_code": entry.exit_code, "error": entry.error}
                       if entry is not None else None)

    seen = doc.get("retention") or {}
    hours = seen.get("hours")
    retention = timedelta(hours=int(hours)) if hours else None
    headroom: list[ShardHeadroom] = []
    if inputs.kinesis_created_at is not None and retention is not None:
        floor = stream_floor(inputs.kinesis_created_at, cfg.baseline.cutover_at)
        kept = Retention.from_cache(retention, seen.get("increases"))
        headroom = stream_headroom(inputs.progress.values(), floor, kept, now)
    doc["headroom"] = {"seconds": headroom[0].remaining.total_seconds() if headroom else None,
                       "shard": headroom[0].shard_id if headroom else None}
    progress = inputs.progress
    doc["shards"] = {"total": len(progress), "active": sum(1 for p in progress.values() if not p.closed),
                     "closed": sum(1 for p in progress.values() if p.closed)}
    thresholds = Thresholds(lag_seconds=cfg.rollback.lag_threshold_seconds, dlq_count=cfg.policy.dlq_threshold.count,
                            dry_run_days=cfg.rollback.dry_run_reminder_days)
    _bring_shard_lag_up_to_date(doc, progress, thresholds)
    assessment = evaluate(doc, now=now, thresholds=thresholds,
                          headroom=headroom[0].remaining if headroom else None, retention=retention,
                          first_run_at=inputs.installed_at)
    return StatusReport(config_label, now, doc, assessment, retention, dict(progress), headroom, inputs.details,
                        verify_enabled=cfg.verify.enabled, existing=getattr(cfg.target, "existing", None),
                        exclude_tables=tuple(cfg.mapping.exclude_tables),
                        include_schemas=tuple(cfg.mapping.include_schemas), first_init_at=inputs.installed_at,
                        never_started=_never_started(doc, inputs, assessment))


def _never_started(doc: Mapping[str, Any], inputs: Inputs, assessment: Assessment) -> bool:
    """Whether replication was certainly never started: init has passed, and nothing else happened
    (the live test of 2026-12-25: a first ``dfr start`` refused after init said ``BROKEN  replication
    is not running``, and ``--wait`` waited for it ``to run again``). Certain only when every record
    says so: systemd's unit of this configuration never ran, no line of a run in the activity log,
    no document of the replicator's, no shard consumed, and the lease was never taken or given back
    (each take, heartbeat, release and freeze counts ``heartbeat_seq``, on whichever host). Without
    systemd it is not claimed. A problem of another kind (another cluster, the restart stop) or a
    command in progress keeps its own screen."""
    unit, state = inputs.unit, inputs.lease
    if (unit is None or unit.load != "loaded" or (doc.get("service") or {}).get("other_config")
            or unit.active != "inactive" or unit.since is not None or unit.exited_at is not None):
        return False
    if (inputs.last_run is not None or inputs.cache is not None or state.heartbeat_seq
            or state.owner_id is not None or state.heartbeat_at is not None or inputs.in_progress
            or any(p.consumed for p in inputs.progress.values())):
        return False
    codes = {r.code for r in assessment.reasons if r.verdict is not Verdict.READY}
    return "process_down" in codes and codes <= {"process_down", "baseline_not_loaded"}


def _unit_doc(unit: Optional[systemd.UnitState], now: datetime) -> Optional[dict[str, Any]]:
    """The service's unit as the document keeps it, with the line status prints."""
    if unit is None:
        return None
    return {"load": unit.load, "active": unit.active, "sub": unit.sub, "result": unit.result,
            "exit_code": unit.exit_code, "pid": unit.main_pid, "restarts": unit.restarts,
            "since": unit.since.isoformat() if unit.since else None,
            "exited_at": unit.exited_at.isoformat() if unit.exited_at else None, "enabled": unit.enabled,
            "text": systemd.describe(unit, now)}


def _bring_shard_lag_up_to_date(doc: dict[str, Any], progress: dict[str, ShardProgress],
                                thresholds: Thresholds) -> None:
    """The cached ``MillisBehindLatest`` figures are those of the document's ``updated_at``, up to
    a minute old; the checkpoint rows read now say which shards reached the tip or their end since
    (``current_shard_lags``). Left as cached when they say nothing newer.

    The canary flag beside them stays the cached one, so the D71 judgement is kept from the same
    moment first: a canary that waited in the backlog of a drain that has ended since is not
    ``canary_stalled`` (it arrives with the backlog; the next document judges it again)."""
    lag = doc.get("lag")
    if not isinstance(lag, dict) or not isinstance(lag.get("shard_millis_behind"), dict):
        return
    lag.setdefault("canary_in_backlog", canary_waits_in_backlog(doc, thresholds))
    measured = lag["shard_millis_behind"]
    updated = doc.get("updated_at")
    current = current_shard_lags(measured, datetime.fromisoformat(updated) if updated else None, progress)
    if current != measured:
        lag["shard_millis_behind"] = current
        lag["max_millis_behind"] = max(current.values(), default=None)


def _details(db: TargetDb) -> dict[str, Any]:
    d = db.dialect
    holds = [{"table": r[0], "pk": r[1], "held_since": as_utc(r[2]).isoformat(),  # type: ignore[union-attr]
              "constraint": r[3]}
             for r in db.fetchall(f"SELECT table_key, pk, held_since, constraint_name FROM {d.meta('hold')} h "
                                  f"WHERE NOT {hold.superseded(d)} ORDER BY held_since LIMIT 5")]
    dead = [{"table": r[0], "count": int(r[1])} for r in db.fetchall(
        f"SELECT table_key, count(*) FROM {d.meta('dlq')} WHERE status = 'pending' GROUP BY table_key "
        "ORDER BY count(*) DESC, table_key LIMIT 10")]
    incomplete = [{"tx_id": r.tx_id, "received": r.received_count, "total": r.total_records,
                   "tables": list(r.table_keys), "first_arrival_at": r.first_arrival_at.isoformat()}
                  for r in ledger.show(db, ("incomplete",), 5)]
    return {"holds": holds, "dlq_by_table": dead, "incomplete_tx": incomplete}


# --------------------------------------------------------------------------- rendering


def _when(value: Any, now: datetime, *, ago: bool = True) -> Optional[str]:
    """``14:32 UTC (4s ago)`` today, ``2026-10-30 09:15 UTC (2d 5h ago)`` otherwise (21-14):
    ``output.when`` (STYLE rule 4; the 2026-12-07 output review, findings X10, X11, S16), from a
    time of the document (ISO text) or a datetime; None for none."""
    moment = value if isinstance(value, datetime) else _parse_moment(value)
    if moment is None:
        return None
    return when(moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc), now, ago=ago)


def seconds_text(value: Optional[float]) -> str:
    """A lag or how far a shard is behind, as status says it: ``0.0s``, ``12.4s``, from a minute on
    ``4m 12s``; ``-`` for none. dfr rollback's lag check says it so too (``shards up to 0.0s
    behind``, never ``0 ms``: the 2026-12-20 retest)."""
    if value is None:
        return "-"
    return f"{value:.1f}s" if value < 60 else format_duration(value)


def _packed(label: str, parts: list[str], *, max_lines: Optional[int] = None) -> list[str]:
    """``label`` and ``parts`` joined by `` · ``, each part on the first line it fits on, a line
    after the first starting with ``·``; a part longer than a line wraps on its own, a later line's
    two cells in, under its text after the ``· `` (the hands-on re-test, Q-66). With
    ``max_lines``, a part that fits on none of that many lines is left out and the last line
    ends with ``· …``. A round in progress, a re-check and a verification process that is down
    made a line of a hundred columns and more."""
    head, indent = f"  {padded(label, 20)}", " " * 22

    def fits(row: list[str], first: bool) -> bool:
        return len(indent) + (0 if first else 2) + cells(" · ".join(row)) <= WIDTH

    rows, left = [[parts[0]]], False
    for part in parts[1:]:
        row = next((r for number, r in enumerate(rows) if fits(r + [part], number == 0)), None)
        if row is not None:
            row.append(part)
        elif max_lines is None or len(rows) < max_lines:
            rows.append([part])
        else:
            left = True
    if left:
        while len(rows[-1]) > 1 and not fits(rows[-1] + ["…"], len(rows) == 1):
            rows[-1].pop()
        rows[-1].append("…")
    lines: list[str] = []
    for number, row in enumerate(rows):
        text = " · ".join(row) if number == 0 else "· " + " · ".join(row)
        lines += _wrap(text, WIDTH, initial_indent=head if number == 0 else indent,
                       subsequent_indent=indent if number == 0 else indent + "  ")
    return lines


# A time as _when writes it is not cut, its age included: `14:32 UTC (4s ago)`, `2026-10-30 09:15
# UTC (2d 5h ago)`, and a `since` before it stays with it: `since 14:19:03 UTC (13m 7s ago)` (the
# hands-on re-test, Q-62: "since" ended a line); output.glued keeps a guide citation whole too.
_TIME = re.compile(r"(?:since )?(?:\d{4}-\d\d-\d\d )?\d\d:\d\d(?::\d\d)? UTC(?: \((?:in )?[0-9dhms ]+?(?: ago)?\))?")


def _wrap(text: str, width: int, *, initial_indent: str = "", subsequent_indent: str = "",
          clauses: bool = False) -> list[str]:
    """Prose wrapped at ``width`` cells (``output.wrap``; V2-16): names such as
    dsql-fallback-replicator stay whole (no breaks on hyphens), and so do times with their age,
    guide citations (``output.glued``) and words joined by ``GLUE`` (``_items``); the last line is
    never one word alone (V2-03). ``clauses``: a headline's two lines break at a clause. Commands
    are never in it: they go on lines of their own."""
    text = glued(_TIME.sub(lambda found: found.group(0).replace(" ", GLUE), text))
    lines = wrap(text, width, initial_indent=initial_indent, subsequent_indent=subsequent_indent, clauses=clauses)
    return [unglued(line) for line in lines]


def _items(parts: list[str]) -> str:
    """``lag 1.8s · 0 held · 0 dead letters`` with each item whole on a line: a wrap breaks only
    at the `` · `` (the 2026-12-07 output review, finding S8: ``0 dead`` / ``letters``)."""
    return " · ".join(part.replace(" ", GLUE) for part in parts)


def _count(n: int, one: str, many: Optional[str] = None) -> str:
    """``output.count``: no ``(s)`` on a screen (STYLE rule 3, X15)."""
    return count(n, one, many)


def _lag_text(doc: dict[str, Any]) -> Optional[str]:
    """``lag 1.8s`` for READY's headline: the canary's, else the furthest shard's."""
    lag = doc.get("lag") or {}
    seconds = lag.get("canary_seconds")
    if seconds is None and lag.get("max_millis_behind") is not None:
        seconds = lag["max_millis_behind"] / 1000
    return f"lag {seconds_text(seconds)}" if seconds is not None else None


def headline(report: StatusReport) -> str:
    """What follows the verdict word: the first reason decides it when it says more than a count (a
    resync, a baseline not loaded, replication starting), and it says ``safe to roll back`` only
    when every replicated table is verified since its last reload (D44, H20)."""
    verdict, reasons = report.assessment.verdict, report.assessment.reasons
    first = reasons[0].code if reasons else None
    if verdict is Verdict.FROZEN:
        # "Completed" only for an apply that finished: the freeze is its first step (D37).
        applied = report.doc.get("cutback") or {}
        if applied.get("finished_at"):
            return f"rollback completed at {_when(applied['finished_at'], report.now)}"
        frozen = _when(report.doc.get("frozen_at"), report.now) or "an unknown time"
        return f"rollback not finished; frozen at {frozen}" if applied else f"frozen by rollback at {frozen}"
    if verdict is Verdict.BROKEN:
        codes = report.assessment.codes
        if first == "process_down":
            return _down_forms(report)[0]
        if first == "sentinel" and "process_down" in codes:
            return "replication is not running; restarts are suppressed"
        if first == "baseline_not_loaded":
            return "the target is not a copy of DSQL yet: not safe to roll back"
        if first == "resync_unfinished":
            left = len((report.doc.get("resync") or {}).get("unfinished") or []) or 1
            return f"an interrupted resync left {_count(left, 'table')} half-reloaded"
        if first == "resync_required":
            return "the target needs a full resync from DSQL: not safe to roll back"
        if first == "target_changed":
            return "target.host reaches another cluster: not safe to roll back"
        return f"replication cannot be trusted now: {_count(len(reasons), 'problem')}"
    if verdict is Verdict.DEGRADED:
        if first == "resync_running":
            return "a resync is reloading tables: not safe to roll back until it ends"
        if first in _LIFTED and len([r for r in reasons if r.verdict is not Verdict.READY]) == 1:
            return _refused_headline(report) if first == "not_verified" else reasons[0].message
        items = sum(1 for r in reasons if r.verdict is not Verdict.READY)
        return f"replication running; check {_count(items, 'item')} before a rollback"
    lag = _lag_text(report.doc)
    return f"replication is current ({lag}): safe to roll back" if lag else "replication is current: safe to roll back"


def _refused_headline(report: StatusReport) -> str:
    """--json's headline while tables wait for a verification after their last reload or the last
    checkpoint reset and nothing else is wrong: rollback refuses them (H20), and what that means is
    said with it (the 2026-12-07 output review, finding S6). Its words are READY's of before
    ``not_verified``, kept as the JSON is."""
    verify = _verify(report)
    total = verify.get("tables")
    if not isinstance(total, int):
        return f"replication is current; no table verified yet: {REFUSED_ALL}"
    unverified = tables_waiting(verify)
    by_state = verify.get("by_state") or {}
    # One table is "it" ("1 of 1 tables ... refuses them": the review of 2026-12-08, R5-screens).
    one = unverified == 1
    why = ((("since its reload" if one else "since their reload")
            if by_state.get("not_verified_since_reload") == unverified else "yet"))
    refused = REFUSED_ONE if one else REFUSED
    return f"replication is current; {unverified} of {count(total, 'table')} not verified {why}: {refused}"


def _verdict_role(report: StatusReport) -> Role:
    """The verdict word's role (V2-02): a planned state bold with no hue, else ``_TINT``'s."""
    verdict = report.assessment.verdict
    if verdict is Verdict.DEGRADED and (lifted := _lifted(report)) is not None and (
            lifted.code != "not_verified" or _verification_on(report)):
        return "planned"            # replication is starting, or a round compares the tables, as planned
    if verdict is Verdict.FROZEN and (report.doc.get("cutback") or {}).get("finished_at"):
        return "planned"            # the rollback completed
    return _TINT[verdict]


def _lifted(report: StatusReport) -> Optional[Reason]:
    """The reason line 1 says by itself (``starting``, ``not_verified``) when it is the only one."""
    reasons = _problems(report)
    if len(reasons) == 1 and reasons[0].code in _LIFTED and report.assessment.reasons[0] is reasons[0]:
        return reasons[0]
    return None


def _problems(report: StatusReport) -> list[Reason]:
    """The reasons that are not notes (a note leaves the verdict READY), in the verdict's order,
    except that changes that may have expired come before replication being down: started again, the
    replicator stops on them (exit 2), so the step that clears the first is the read from the oldest
    record."""
    found = [r for r in report.assessment.reasons if r.verdict is not Verdict.READY]
    codes = [r.code for r in found]
    if "headroom_expired" in codes and "process_down" in codes and codes.index("process_down") < codes.index(
            "headroom_expired"):
        expired = found.pop(codes.index("headroom_expired"))
        found.insert(codes.index("process_down"), expired)
    return found


def _verify(report: StatusReport) -> dict[str, Any]:
    found = report.doc.get("verify")
    return found if isinstance(found, dict) else {}


def _number(value: Any) -> int:
    return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else 0


def _verification_on(report: StatusReport) -> bool:
    """Continuous verification compares the tables: the replicator's word when its document says,
    else the configuration's (its first document has no verify block)."""
    enabled = _verify(report).get("enabled")
    return (report.verify_enabled if enabled is None else enabled) is not False


def _differing(verify: Mapping[str, Any]) -> int:
    """The tables that differ from DSQL: ``by_state['differs']`` (the trust's count, so that line 1's
    counts agree), else ``mismatching``."""
    by_state = verify.get("by_state") if isinstance(verify.get("by_state"), dict) else {}
    return _number(by_state.get("differs")) or _number(verify.get("mismatching"))


def _never_wrote(report: StatusReport) -> bool:
    """Whether every difference is on a row replication never wrote (canonical 4), as verify claims
    it: each differing table's differences outside its watermarks (``mismatching_unwritten``), no
    hold or dead letter pending (they leave no watermark), and the first init less than verify's
    ``WATERMARK_HORIZON`` ago (watermark GC cannot have removed any yet)."""
    from .verify_cmd import WATERMARK_HORIZON

    verify, counts = _verify(report), report.doc.get("counts") or {}
    mismatching, unwritten = _number(verify.get("mismatching")), verify.get("mismatching_unwritten")
    if not mismatching or isinstance(unwritten, bool) or not isinstance(unwritten, int) or unwritten != mismatching:
        return False
    if _number(counts.get("hold")) or _number(counts.get("dlq_pending")):
        return False
    first = report.first_init_at
    return first is not None and report.now - first < WATERMARK_HORIZON


def _differ_word(k: int) -> str:
    return "differs" if k == 1 else "differ"


def _names_text(names: Sequence[str], total: int, *, width: int = WIDTH, lead: str = "  ✗ ") -> str:
    """``a, b, c and 2 more``: as many of ``names`` as fit after ``lead`` within ``width`` cells, then
    how many more of ``total``; all of them ``a, b and c``. At least one name: one too long for the
    row stands alone at its text column (``blocker_row`` wraps it)."""
    for shown in range(len(names), 0, -1):
        rest = max(0, total - shown)
        kept = list(names[:shown])
        text = (", ".join(kept) + f" and {rest} more" if rest else
                ", ".join(kept[:-1]) + f" and {kept[-1]}" if len(kept) > 1 else kept[0])
        if cells(lead + text) <= width:
            return text
    return f"{names[0]} and {total - 1} more" if total > 1 else names[0]


def _cut(message: str) -> Optional[str]:
    """``message`` up to its first clause that explains (`` (``, ``: ``, `` — ``, ``, e.g. ``,
    ``, so ``): line 1's short form of a reason whose message passes 76 cells."""
    found = sorted(at for at in (message.find(mark) for mark in (" (", ": ", " — ", ", e.g. ", ", so ")) if at > 0)
    return next((message[:at] for at in found if len(message[:at].split()) >= 3), None)


def _pick(word: str, forms: Sequence[str]) -> str:
    """The first of ``forms`` (longest first) whose line 1 fits 76 cells, else the last."""
    for form in forms:
        if cells(f"{word}  {form}") <= WIDTH:
            return form
    return forms[-1]


# Line 1 of a reason that says it in other words than its message (the message goes on its ✗ row).
_GENERIC = {Verdict.BROKEN: "replication cannot be trusted now", Verdict.DEGRADED: "replication has a problem to clear"}


def _reason_forms(reason: Reason) -> list[str]:
    forms = [reason.message]
    for form in (_cut(reason.message), _SHORT.get(reason.code), _GENERIC.get(reason.verdict)):
        if form and form not in forms:
            forms.append(form)
    return forms


READY_STATE = "replication is current; every table matches DSQL"
NOT_READY_YET = "not ready to roll back yet"


def _unverified_forms(report: StatusReport) -> list[str]:
    """Line 1 while tables have no verification result (``not_verified``: the rollback refuses them,
    and status answers whether a rollback is safe now): ``not ready to roll back yet: comparing
    tables (1 of 7 done)``, with the live line's words (``_doing``), the re-check's time and the
    time left in the round where the line has room; with verification off, how many are not
    verified."""
    verify = _verify(report)
    total = verify.get("tables")
    if not isinstance(total, int):
        return [f"{NOT_READY_YET}: comparing tables" if _verification_on(report) else "no table verified yet"]
    if not _verification_on(report):
        return [f"{tables_waiting(verify)} of {count(total, 'table')} not verified yet"]
    done = f"({total - tables_left(verify)} of {total} done"
    left = round_left(report.doc, report.now)
    ends = [*([f", about {format_duration(eta.rounded(left))} left)"] if left is not None else []), ")"]
    return [f"{NOT_READY_YET}: {what} {done}{end}" for what in _round_words(verify, report.now) for end in ends]


def _mismatch_forms(report: StatusReport) -> tuple[list[str], list[str]]:
    """verify_mismatch's line 1 and rows: the round's progress while tables are left to compare
    (``comparing tables (4 of 7 done, 3 differ)``, the live line's words); once none is, canonical 4's fact
    (``5 tables differ from DSQL, only in rows replication never wrote``, or ``5 of 7 tables differ
    from DSQL`` when that cannot be claimed) with the tables on a ✗ row."""
    verify = _verify(report)
    k = _differing(verify) or 1
    total = verify.get("tables")
    left = tables_left(verify)
    if left and _verification_on(report) and isinstance(total, int):
        words, done = _round_words(verify, report.now), f"({total - left} of {total} done"
        differ = f"{done}, {k} {_differ_word(k)}"
        eta_left = round_left(report.doc, report.now)
        ends = [*([f", about {format_duration(eta.rounded(eta_left))} left)"] if eta_left is not None else []), ")"]
        return [*(f"{what} {differ}{end}" for what in words for end in ends), f"{words[-1]} {done})"], []
    from .verify_cmd import NEVER_WROTE      # verify's own words (canonical 4); lazy: no import cycle

    forms = [f"{count(k, 'table')} {_differ_word(k)} from DSQL, {NEVER_WROTE}"] if _never_wrote(report) else []
    forms.append(f"{k} of {count(total, 'table')} {_differ_word(k)} from DSQL" if isinstance(total, int)
                 else f"{count(k, 'table')} {_differ_word(k)} from DSQL")
    names = sorted(str(t) for t in verify.get("mismatching_tables") or [])
    return forms, [_names_text(names, max(k, len(names)))] if names else []


def _resync_forms(report: StatusReport) -> list[str]:
    resync = report.doc.get("resync") or {}
    tables = list(resync.get("tables") or [])
    done = len(resync.get("done") or [])
    left = resync.get("eta_seconds")
    timed = isinstance(left, (int, float)) and not isinstance(left, bool) and left > 0
    return ([f"a resync is reloading tables ({done} of {len(tables)} done, about "
             f"{format_duration(eta.rounded(left))} left)"] if tables and timed else []) + \
        ([f"a resync is reloading tables ({done} of {len(tables)} done)"] if tables else []) + \
        ["a resync is reloading tables"]


def _down_forms(report: StatusReport) -> list[str]:
    """process_down's line 1: ``replication is stopped (since 22:05 UTC)`` after a stop on purpose
    (``health.stopped_at``, as bare dfr says it), else ``replication is not running``."""
    stopped = stopped_at(report.doc)
    if stopped is None:
        return ["replication is not running"]
    return [f"replication is stopped (since {when(stopped, report.now, ago=False)})", "replication is stopped"]


def _fixed_forms(report: StatusReport, code: str) -> Optional[list[str]]:
    """Line 1 of a BROKEN reason that says the state in fewer words than its message."""
    if code == "baseline_not_loaded":
        return ["the target is not a copy of DSQL yet"]
    if code == "resync_unfinished":
        left = len((report.doc.get("resync") or {}).get("unfinished") or []) or 1
        return [f"an interrupted resync left {count(left, 'table')} half-reloaded"]
    if code == "resync_required":
        return ["the target needs a full resync from DSQL"]
    if code == "target_changed":
        return ["target.host reaches another cluster"]
    return None


def screen_state(report: StatusReport, *, verbose: bool = True) -> tuple[str, list[str]]:
    """Line 1's state after the verdict word (one state, within 76 cells with it: conventions §1)
    and the facts of the ✗ rows under it: each problem line 1 does not say, in its own words. A
    shortened line 1 puts what it left off on the first row. FROZEN's line says the freeze; a
    row only for an apply that stopped after it (what the application's writes would meet).
    Not ``verbose``: a row of another reason keeps to one line (its message up to the clause
    that explains, ``_cut``), as conventions §2 has them; --verbose's rows are whole."""
    verdict = report.assessment.verdict
    word = verdict.value
    problems = _problems(report)
    running = _taking_down(report)
    if running is not None:
        # A teardown takes the fallback down: that is the state (bare dfr's, problem 63), whatever
        # replication's reasons say meanwhile; --verbose keeps them as rows.
        from .next_cmd import teardown_running_forms     # lazy: next_cmd imports this module

        return _pick(word, teardown_running_forms(running, report.now)), [r.message for r in problems] if verbose else []
    if verdict is Verdict.FROZEN:
        return _pick(word, [headline(report)]), [r.message for r in problems if r.code == "cutback_unfinished"]
    if verdict is Verdict.READY or not problems:
        return _pick(word, [READY_STATE]), []
    first, rest = problems[0], problems[1:]
    if first.code == "verify_mismatch" and tables_left(_verify(report)) and _verification_on(report):
        rest = [r for r in rest if r.code != "not_verified"]        # line 1 counts them (_mismatch_forms)
    facts: list[str] = []
    if first.code == "sentinel" and "process_down" in report.assessment.codes:
        # One cause, one row: the error that stopped it (its start clears the stop).
        forms, facts = ["replication is not running: it stopped after repeated errors"], [first.message]
        rest = [r for r in rest if r.code != "process_down"]
    elif first.code == "process_down":
        forms = _down_forms(report)
        # The cause of a stop systemd does not restart (exit 2): its row, as the sentinel's.
        note = action_for("process_down", report.doc) or ""
        if note.startswith(STOPPED_WITH_EXIT):
            facts = [note.split("; see what stops it", 1)[0]]
    elif first.code == "starting":
        forms = ["replication is starting"]
    elif first.code == "not_verified":
        forms = _unverified_forms(report)
    elif first.code == "resync_running":
        forms = _resync_forms(report)
    elif first.code == "verify_mismatch":
        forms, facts = _mismatch_forms(report)
    elif first.code in ("verify_failing", "verify_incomplete"):
        # A fact told once (conventions §2): line 1 says what, the ✗ row which tables (--wait ends
        # on these too, G07); the whole message, its example and error, is --verbose's row.
        v = _verify(report)
        key = "failing_tables" if first.code == "verify_failing" else "extra_rows_not_checked"
        names = sorted(str(t) for t in (v.get(key) or {}))
        forms = [f for f in (_cut(first.message), _SHORT.get(first.code)) if f] or [first.message]
        total = (max(len(names), _number(v.get("extra_rows_not_checked_count"))) if key == "extra_rows_not_checked"
                 else len(names))
        facts = [first.message] if verbose else ([_names_text(names, total)] if names else [])
    elif (fixed := _fixed_forms(report, first.code)) is not None:
        forms, facts = fixed, [first.message]
    else:
        forms = _reason_forms(first)
    said = _pick(word, forms)
    if not facts and first.code not in ("process_down", "starting", "not_verified", "resync_running",
                                        "verify_mismatch", "verify_failing", "verify_incomplete") and said != first.message:
        facts = [_rest_of(first.message, said)]
    return said, facts + [r.message if verbose else _one_line(r.message) for r in rest]


def _one_line(message: str) -> str:
    """A ✗ row's text that keeps to one line: the message when it does, else up to its first
    clause that explains."""
    if cells(message) <= WIDTH - 4:
        return message
    return _cut(message) or message


def _rest_of(message: str, said: str) -> str:
    """The first ✗ row of a reason line 1 shortened: what the cut left off when it is a clause of
    its own (after `` — `` or ``: ``: ``rollback would lose it``, the names), past a parenthesis
    the clause after it (its example is --verbose's), else the message."""
    tail = message[len(said):] if message.startswith(said) else ""
    if tail.startswith(" (") and ")" in tail:
        inside, tail = tail[2:tail.index(")")], tail[tail.index(")") + 1:]
        if not tail:
            return inside
    for mark in (" — ", ": ", "; "):
        if tail.startswith(mark) and tail[len(mark):]:
            return tail[len(mark):]
    return message


def state_forms(report: StatusReport) -> list[str]:
    """Line 1's state as ``output.status_line`` takes it (its forms; one here, already fitted)."""
    return [screen_state(report)[0]]


def _running(doc: Mapping[str, Any], now: datetime) -> list[operation.InProgress]:
    """The commands in progress a screen shows (``meta/operation``): one whose lock proves it, and a
    row left over by one that ended without taking it away, for ``operation.LEFT_OVER`` after its
    start. The resync's is left out while the resync's own words show it running."""
    resync_running = bool((doc.get("resync") or {}).get("running"))
    return [entry for entry in operation.entries(doc.get("in_progress"))
            if entry.shown(now) and not (entry.kind == "resync" and not entry.stale and resync_running)]


def _taking_down(report: StatusReport) -> Optional[operation.InProgress]:
    """A teardown that takes the fallback down now (past its question, or its row not written yet):
    line 1 says it and its one step is to let it finish, as bare dfr's (``next_cmd.teardown_running``;
    the second review of the 2026-12-19 fixes: status said ``dfr start`` in the middle of one)."""
    from .next_cmd import teardown_running     # lazy: next_cmd imports this module

    return teardown_running(operation.entries(report.doc.get("in_progress")))


def _asking(report: StatusReport) -> Optional[operation.InProgress]:
    """A teardown in progress at its question: until its operator answers or ends it, a step that
    acts waits (bare dfr's ``let_it_finish``)."""
    return next((entry for entry in operation.entries(report.doc.get("in_progress"))
                 if entry.kind == "teardown" and not entry.stale and entry.phase in operation.ASKING), None)


def in_progress_items(doc: Mapping[str, Any], now: datetime) -> list[tuple[str, str, str]]:
    """The commands in progress, each with its mark and label: ``·`` ``in progress`` while its lock
    proves it (with what it refuses until it ends: B-UX-1), ``!`` ``left over`` for a row whose
    process ended without taking it away. --verbose's rows and the rollback's checks use them; the
    default screen has one ``!`` row each (``render``)."""
    return [("!", "left over", entry.text(now)) if entry.stale else ("·", "in progress", entry.text(now, refusing=True))
            for entry in _running(doc, now)]


def _step(report: StatusReport, *, watch: bool = False, waited_out: bool = False) -> Optional[tuple[str, Command]]:
    """The one next: (conventions §3): its label and its command, for the first problem (decision
    4); a wait is ``dfr status --wait`` (none in a watch, which is one: G07); READY's only when a
    note asks for an action (G07)."""
    from .next_cmd import LET_IT_FINISH     # lazy: next_cmd imports this module

    if _taking_down(report) is not None:
        return None if watch else (LET_IT_FINISH, dfr("status"))
    held = _held(report, watch=watch, waited_out=waited_out)
    if held is not None:
        return None if watch else (f"once {held.by or 'whoever started it'} answers or ends it, see where it stands",
                                   dfr("status"))
    return _own_step(report, watch=watch, waited_out=waited_out)


def _held(report: StatusReport, *, watch: bool = False, waited_out: bool = False) -> Optional[operation.InProgress]:
    """The teardown at its question (``_asking``) when it holds back status's own step, one that
    acts (any but a ``dfr status``), as bare dfr's ``let_it_finish``; None otherwise."""
    asking = _asking(report)
    if asking is None:
        return None
    step = _own_step(report, watch=watch, waited_out=waited_out)
    if step is None or shown(step[1].text).split()[:2] == ["dfr", "status"]:
        return None
    return asking


def _own_step(report: StatusReport, *, watch: bool = False, waited_out: bool = False) -> Optional[tuple[str, Command]]:
    """``_step`` without the commands in progress: status's own reasons."""
    doc, verdict = report.doc, report.assessment.verdict

    def waiting(label: str = WAIT_LABEL) -> Optional[tuple[str, Command]]:
        if watch:
            return None
        return (label.replace("wait until", "wait again until", 1) if waited_out else label), WAIT

    if verdict is Verdict.FROZEN:
        if "cutback_unfinished" in report.assessment.codes:
            return STEPS["cutback_unfinished"], dfr("rollback")
        return STEPS["frozen"], dfr("help", "frozen")
    problems = _problems(report)
    if problems:
        first = problems[0].code
        if first == "verify_mismatch":
            if tables_left(_verify(report)) and _verification_on(report):
                return waiting()
            if _never_wrote(report):
                # verify's own step (canonical 4); lazy: no import cycle.
                from .verify_cmd import DECIDE, DECIDE_HELP

                return DECIDE, DECIDE_HELP
            return STEPS["verify_mismatch"], dfr("help", "verify_mismatch")
        if first == "not_verified":
            if _verification_on(report):
                return waiting()
            one = tables_waiting(_verify(report)) == 1
            return f"verify {'it' if one else 'them'} while DSQL is up (verification is off)", dfr("verify")
        if first in _WAITS:
            return waiting(WAIT_LABEL if first in ("starting", "resync_running") else STEPS[first])
        return _reason_step(report, first)
    for note in report.assessment.reasons:
        if note.code in ("dry_run_overdue", "config_not_applied"):
            return _reason_step(report, note.code)
    return None


def _reason_step(report: StatusReport, code: str) -> tuple[str, Command]:
    """A reason's label (``STEPS``) and its first command (``health.commands_for``); a reason no
    command clears: ``read what to do`` with ``dfr help <code>``."""
    doc = report.doc
    commands = commands_for(code, doc, existing=report.existing)
    if not commands:
        return "read what to do", dfr("help", code)
    command = commands[0]
    label = STEPS.get(code, "read what to do")
    if code == "process_down":
        label = _down_label(action_for(code, doc) or "", command)
    elif code in ("headroom_critical", "headroom_low") and (doc.get("process") or {}).get("alive"):
        label = "see what slows replication"
    elif code == "dry_run_overdue":
        days = (doc.get("dry_run") or {}).get("days_ago")
        if isinstance(days, int) and not isinstance(days, bool):
            label = f"{label} (none for {count(days, 'day')})"
    return label, command


def _down_label(note: str, command: Command) -> str:
    """process_down's label, by its command (``health._process_down`` picks it by how the replicator
    stopped)."""
    words = shown(command.text).split()
    if words[-1:] == ["run"]:           # a rehearsal's: in the foreground, its log on its terminal
        return "start replication in a terminal of its own"
    if words[:2] == ["dfr", "start"]:
        return STEPS["process_down"]
    if words[:2] == ["dfr", "check"]:
        return "see what stops replication"
    if note.startswith("systemd restarts"):
        return "see why replication stops"
    return "see why replication has not begun"


def _next(report: StatusReport, *, color: bool = False, watch: bool = False, waited_out: bool = False) -> list[str]:
    step = _step(report, watch=watch, waited_out=waited_out)
    return next_block(step[0], step[1], color=color) if step is not None else []


def round_left(doc: Mapping[str, Any], now: datetime) -> Optional[float]:
    """The seconds the verification round has left now: the document's ``round_eta_seconds`` (the
    replicator writes it, up to a minute before) less the time since it was written; None without
    one, or once it has run out."""
    verify = doc.get("verify") or {}
    seconds = verify.get("round_eta_seconds")
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        return None
    written = _parse_moment((doc.get("cache") or {}).get("updated_at") or doc.get("updated_at"))
    left = float(seconds) - (max((now - written).total_seconds(), 0.0) if written is not None else 0.0)
    return left if left > 0 else None


def render(report: StatusReport, *, verbose: bool = False, color: bool = False, watch: bool = False,
           room: Optional[tuple[int, int]] = None, waited_out: bool = False, took: Optional[float] = None) -> str:
    """The screen (the 2026-12-18 redesign, G07): line 1 (the verdict word and one state), a ``✗``
    row for each problem it does not say (``MAX_REASONS`` at most) and a ``!`` row for each command
    in progress, then one next: (``_step``). Status is a view: line 1 is its activity record's (no
    rendering kept). A configuration other than the service's (a rehearsal) is named above it.

    ``verbose``: every ✗ row, the figure rows (``Reasons`` first) and the lists, next: last.
    ``watch`` (``--watch``): no next: for a wait (the frame is one); ``room``: the terminal's (rows,
    columns), which a frame fits by losing ✗ rows from its end. ``waited_out``: ``--wait`` reached
    its limit first (``wait again until every table is compared``). ``took``: the seconds of a
    ``--wait`` that ended on its own, said at line 1's end from a minute on (``_with_total``)."""
    title = _title(report.config_label, color=color) if report.config_label != HOST_CONFIG else []
    said, facts = screen_state(report, verbose=verbose)
    first = _line_one(report, color=color, said=_with_total(report, said, took))
    marks = [blocker_row(fact, color=color) for fact in (facts if verbose else facts[:MAX_REASONS])]
    from .next_cmd import in_progress_text   # G02's one-line left-over row; lazy: no import cycle

    left = _left_at_freeze(report)
    # One line each (conventions §2): a left-over row as bare dfr says it (``… ended without
    # finishing (13:32 UTC)``), on the default screen and with --verbose (G07 code_changes). A
    # running teardown is line 1 (no row); one at its question that holds next: back is a ✗.
    nexts = _next(report, color=color, watch=watch, waited_out=waited_out)
    named, holder = _taking_down(report), _held(report, watch=watch, waited_out=waited_out)
    looks = [look_row(text, color=color) for text in ([left] if left else [])]
    for entry in _running(report.doc, report.now):
        if entry == named:
            continue
        text = in_progress_text(entry, report.now) if entry.stale else entry.text(report.now)
        looks.append(blocker_row(text, color=color) if entry == holder else look_row(text, color=color))
    if verbose:
        lines = [*title, first, *marks, *looks, "", *_figures(report, color=color)]
        return "\n".join([*lines, *(["", *nexts] if nexts else [])])

    def screen() -> list[str]:
        lines = [*title, first, *marks, *looks, *(["", *nexts] if nexts else [])]
        return "\n".join(lines).split("\n")

    lines = screen()
    while marks and over_cap(lines, SCREEN_LINES, room):
        marks.pop()
        lines = screen()
    return "\n".join(lines)


def _with_total(report: StatusReport, said: str, took: Optional[float]) -> str:
    """Line 1's state with a wait's total at its end (`` (34m 10s)`` from a minute on: conventions
    §1, ``output.total``) when line 1 still fits 76 cells with it. The never-wrote line tries dfr
    verify's own shorter words first (``5 tables differ, only in rows replication never wrote``).
    Otherwise ``said`` as it is, with no total: no other word is cut for it."""
    end = total_text(took)
    if not end:
        return said
    from .verify_cmd import NEVER_WROTE      # lazy: no import cycle

    forms, long = [said], f" from DSQL, {NEVER_WROTE}"
    if said.endswith(long):
        forms.append(said[:-len(long)] + f", {NEVER_WROTE}")
    word = report.assessment.verdict.value
    return next((form + end for form in forms if cells(f"{word}  {form}{end}") <= WIDTH), said)


def _left_at_freeze(report: StatusReport) -> Optional[str]:
    """FROZEN's ``!`` row: the records replication had not applied at the freeze, which the
    application on the target does not have (they can only be reviewed by hand now)."""
    if report.assessment.verdict is not Verdict.FROZEN:
        return None
    counts = report.doc.get("counts") or {}
    left = [count(int(counts.get(key) or 0), noun) for key, noun in (
        ("hold", "hold"), ("dlq_pending", "dead letter"), ("incomplete_tx", "incomplete transaction"))
        if int(counts.get(key) or 0)]
    return f"left at the freeze: {', '.join(left)}, listed with --verbose" if left else None


def _title(config_label: str, *, color: bool = False) -> list[str]:
    """The title (V2-09): ``dfr 0.1.0 status: <path>``, a path that does not fit alone on the next
    line; dim for the host's own configuration (``output.title_lines``)."""
    return title_lines("status", config_label, color=color, width=WIDTH)


def _figures(report: StatusReport, *, color: bool = False) -> list[str]:
    doc, now = report.doc, report.now
    # Every reason's code, notes marked (G07): for ``dfr help <code>`` and the runbook's table.
    codes = [r.code + (" (a note)" if r.verdict is Verdict.READY else "") for r in report.assessment.reasons]
    lines: list[str] = _row("Reasons", " · ".join(codes)) if codes else []
    lag, counts, tables = doc.get("lag") or {}, doc["counts"], doc.get("tables") or {}
    frozen = bool(doc.get("frozen_at"))
    # The replicator's last figures, from before it stopped, are not now's: the Lag row is what a
    # rollback now could lose, and the shard rows already say so (the 2026-12-07 output review,
    # finding S4).
    down = not frozen and not (doc.get("process") or {}).get("alive")
    if frozen:
        canary = _FROZEN            # the replicator's last document, from before the freeze
    elif lag.get("canary_enabled") is False:
        canary = "off"
    elif down:
        canary = RUN_DOWN
    elif lag.get("canary_writer_ok") is False:
        canary = "not measured"     # the cached figure is the last one before the writes failed
    elif lag.get("canary_seconds") is None:
        canary = "no canary yet"
    else:
        canary = seconds_text(lag["canary_seconds"])
    applied = _when(lag.get("last_applied_at"), now)
    # What a rollback now could lose, and when a change last arrived: one line, one question.
    lines += _row("Lag", canary + (f" · last change applied {applied}" if applied else ""))
    throughput = doc.get("throughput") or {}
    if down:
        # "(to 13:32 UTC)" is one word to the wrap: "(to" ended a line, the time began the next.
        until = _when(doc.get("updated_at"), now, ago=False)
        lines += _row("Changes applied", "none since replication stopped" + (
            f"; {throughput.get('rows_1h', 0):,} in its last hour" + (f" (to{GLUE}{until})" if until else "")
            if throughput else ""))
    elif not frozen:
        # The hour only: the minute's figure is the whole minute before the replicator's last
        # document, up to two minutes old, and read beside "last change applied … ago" as false (the
        # hands-on re-test, Q-63).
        lines += _row("Changes applied", f"{throughput.get('rows_1h', 0):,} in the last hour" if throughput else "-")
    oldest = counts.get("hold_oldest_seconds")
    hold_age = f" (oldest {format_duration(oldest)})" if counts["hold"] and oldest is not None else ""
    # Each count whole on its line, as the Last seen row's (S8): "1 incomplete" / "transaction" read as two.
    lines += _row("Left at the freeze" if frozen else "Not applied yet",
                  _items([f"{counts['hold']} held{hold_age}", _plural(counts['dlq_pending'], 'dead letter'),
                          _plural(counts['incomplete_tx'], 'incomplete transaction')]))
    if tables:
        # In start's and init's words (G07): "1 ok" beside "1 of 7 tables verified" read as one count.
        lines += _row("Tables", tables_text(tables))
    if not frozen:      # nothing is verified any more: the JSON keeps the last figures
        lines += _packed("Last verified", _verified_parts(doc, now))
        resync = _resync_row(doc.get("resync") or {}, now)
        if resync:
            lines += _row("Resync", resync)
    for _, label, text in in_progress_items(doc, now):      # a rollback finishing on a frozen target too
        lines += _row(label.capitalize(), text)
    stream = doc.get("stream") or {}
    lines += _row("CDC stream", stream.get("status") or "unknown")
    lines += _row("Service", _service_text(report))
    target = doc.get("target") or {}
    if target.get("text") and not frozen:
        # The clone and its original only; --json keeps the whole text (G07).
        lines += _row("Target", str(target["text"]).removesuffix(", as the first init recorded"))
    if not frozen:
        lines += _row("Safety margin", _headroom_text(report))
    ledger_doc = doc.get("ledger") or {}
    if ledger_doc.get("untracked_records"):
        lines += _row("Transactions", "no completeness evidence: stream predates envelope 1.1")
    if not frozen:
        lines += _notices_row(doc)
    cache = doc["cache"]
    lines += _row("Updated", (_when(cache.get("updated_at"), now) or "-") if cache.get("present")
                  else "not yet (the replicator has not written its status)")
    lines += _verbose(report, color=color)
    return lines


def _service_text(report: StatusReport) -> str:
    """The unit as systemd sees it (the Service line, §3.3); without systemd, the replicator's own
    figures."""
    doc, now = report.doc, report.now
    unit = doc.get("service") or {}
    process = doc["process"]
    if unit.get("text") and unit.get("load") == "loaded":
        text = str(unit["text"])
        if unit.get("active") == "active":
            text += f" · {_plural(int(unit.get('restarts') or 0), 'restart')}"
        return text
    if process.get("alive"):
        started = process.get("started_at")
        moment = _parse_moment(started)
        up = format_duration((now - moment).total_seconds()) if moment else "?"
        return f"pid {process.get('pid', '?')} · up {up}"
    age = process.get("heartbeat_age_seconds")
    return ("stopped by the rollback" if doc.get("frozen_at") else
            "not running" + (f" ({format_duration(age)})" if age is not None else ""))


def _notices_row(doc: dict[str, Any]) -> list[str]:
    """Where the replicator's notices of a verdict change go, or that none is set (a choice made at
    configure: the row alone, G07)."""
    topic = (doc.get("notifications") or {}).get("sns_topic_arn")
    if topic:
        parts = str(topic).split(":")
        name, region = (parts[5], parts[3]) if len(parts) >= 6 else (str(topic), None)
        return _row("Notices", f"verdict changes go to {name}" + (f" ({region})" if region else ""))
    return _row("Notices", NO_TOPIC)


def _resync_row(resync: dict[str, Any], now: datetime) -> Optional[str]:
    """The newest resync (H21): where it is while it runs, how it ended, what an interrupted one
    left. None when there has been none."""
    tables = list(resync.get("tables") or [])
    by = f" by {resync['by']}" if resync.get("by") else ""
    unfinished = [row for row in resync.get("unfinished") or [] if isinstance(row, dict)]
    if resync.get("running"):
        parts = [f"{len(resync.get('done') or [])} of {_count(len(tables), 'table')} done"]
        current = resync.get("current") or {}
        if current.get("table"):
            rows, estimate = int(current.get("rows") or 0), current.get("estimate")
            parts.append(f"{current['table']} {rows:,} of about {_count(int(estimate), 'row')}" if estimate
                         else f"{current['table']} {_count(rows, 'row')}")
        left = resync.get("eta_seconds")
        if isinstance(left, (int, float)) and not isinstance(left, bool) and left > 0:
            parts.append(f"about {format_duration(eta.rounded(left))} left")      # other6, D22
        started = _when(resync.get("started_at"), now)
        if started:
            parts.append(f"started {started}{by}")
        return " · ".join(parts)
    text = None
    if resync.get("run_id"):
        finished = _when(resync.get("finished_at"), now)
        started, ended = _parse_moment(resync.get("started_at")), _parse_moment(resync.get("finished_at"))
        took = f" ({format_duration((ended - started).total_seconds())})" if started and ended else ""
        rows = f", {_count(int(resync['rows']), 'row')}" if resync.get("rows") is not None else ""
        result = str(resync.get("result") or "")
        if result == "done" and finished:
            text = f"done {finished}{by}: {_count(len(tables), 'table')}{rows}{took}"
        elif finished:
            done = len(resync.get("done") or [])
            text = f"{result or 'ended'} {finished}{by}: {done} of {_count(len(tables), 'table')} done"
        else:
            text = f"started {_when(resync.get('started_at'), now) or '?'}{by}: it ended without a result"
    if unfinished:
        first = unfinished[0]
        left = (f"left half-reloaded: {first.get('table')} ({first.get('phase')} phase since "
                f"{_when(first.get('since'), now) or '?'})" + (f" and {_count(len(unfinished) - 1, 'more table')}"
                                                               if len(unfinished) > 1 else ""))
        text = f"{text} · {left}" if text else left
    return text


def _plural(number: int, noun: str) -> str:
    return count(number, noun)


def _row(label: str, value: str) -> list[str]:
    """One topic per line; a long value wraps under itself, not under the label."""
    return _wrap(value, WIDTH, initial_indent=f"  {padded(label, 20)}", subsequent_indent=" " * 22) or [f"  {label}"]


_STATE_WORDS = {"not_verified_since_reload": "not verified since their reload",
                "not_verified_since_reset": "not verified since the checkpoint reset",
                "reloading": "reloading", "reload_unfinished": "left half-reloaded",
                "differs": "differ", "never": "never verified"}
# The tables a dead-letter purge left unverified (the verify block's ``purge``, batch B's D17).
PURGE_WORDS = "not verified since the dead-letter purge"


def _verified_parts(doc: Mapping[str, Any], now: datetime) -> list[str]:
    """The ``Last verified`` row's parts: first what rollback's check of verified tables rests on
    (the count, the oldest match, the tables that differ, by name), then progress (the table being
    compared, a verification process that is down, the round when it is not the count of the tables
    not verified, a re-check, the time the round has left), then the unverified tables by name (H25). Each table is said once (the
    hands-on re-test, P-12 (1), (3)): a table re-checked alone is named by its re-check, not also
    "verifying" nor among the never-verified names; tables re-checked together are counted
    (``re-checking 6 tables in 2m 18s``: the round sets them aside, the retest of 2026-12-23) and
    named in their list. The tables that differ, when the document lists them all, are not also
    among the unverified names."""
    verify: dict[str, Any] = doc.get("verify") or {}
    total = verify.get("tables")
    unverified = int(verify.get("unverified") or 0)
    parts = [f"{(total - unverified) if isinstance(total, int) else '?'} of {_count(total, 'table')} verified"
             if isinstance(total, int) else "no table verified yet"]
    if verify.get("enabled") is False:
        parts.append("continuous verification off")
    verified = _when(verify.get("oldest_last_match_at"), now)
    if verified:
        parts.append(f"oldest match {verified}: {verify.get('oldest_table')}")
    differ = sorted({str(t) for t in verify.get("mismatching_tables") or []})
    mismatching = max(int(verify.get("mismatching") or 0), len(differ))
    if differ:
        more = f" … and {mismatching - len(differ)} more" if mismatching > len(differ) else ""
        parts.append(f"{mismatching} {_differ_word(mismatching)}: {', '.join(differ)}{more}")
    rechecking = verify.get("rechecking") or {}
    several = _number(rechecking.get("tables")) > 1     # no ``tables`` (an older run's document): one
    again = None if several else rechecking.get("table")    # named below by its re-check, not again
    current = verify.get(VERIFY_CURRENT)
    if isinstance(current, dict) and current.get("table"):
        rows, estimate = int(current.get("rows") or 0), current.get("estimate")
        # More rows than the estimate: the estimate was wrong, the count is not ("572 of about 500").
        if current["table"] != again:
            counted = (f"{rows:,} of about {_count(int(estimate), 'row')}" if estimate and rows <= int(estimate)
                       else _count(rows, "row"))
            parts.append(f"verifying {current['table']} ({counted})")
    elif verify.get("current_table") and verify["current_table"] != again:
        parts.append(f"verifying {verify['current_table']}")
    child = verify.get("process") or {}
    if child and not child.get("alive"):
        parts.append(f"verify process down ({_count(int(child.get('restarts') or 0), 'restart')}, exit "
                     f"{child.get('last_exit_code')})")
    remaining = round_left(doc, now)
    if remaining is not None:       # line 1 has no room for it before the first round's end
        parts.append(f"about {format_duration(eta.rounded(remaining))} left in the round")
    left = verify.get("round_tables_left")
    if left and left not in (unverified, tables_left(verify)):     # the count of the tables not verified yet: said
        parts.append(f"round: {left} of {verify.get('tables')} left")
    if rechecking:      # a table with differences waits minutes before they are looked at again
        due = _parse_moment(rechecking.get("recheck_at"))
        when = ("?" if due is None else f"in {format_duration((due - now).total_seconds())}" if due > now
                else "now")
        keys = _count(int(rechecking.get("keys") or 0), "key")
        what = (_count(_number(rechecking.get("tables")), "table") if several
                else f"{rechecking.get('table')} ({keys})")
        parts.append(f"re-checking {what} {when}")
    unsearched = verify.get("extra_rows_not_checked") or {}
    if unsearched:
        parts.append(f"{verify.get('extra_rows_not_checked_count') or len(unsearched)} cannot be searched for extra "
                     "rows")
    names = [str(t) for t in verify.get("unverified_tables") or []]
    by_state = {state: int(n) for state, n in (verify.get("by_state") or {}).items() if state != "verified"}
    unlisted = unverified - len(names)
    if differ:
        # Named above with their count: the rest is listed and counted without them, and when
        # they filled the list the others are still counted (the review's B4-S1: those went
        # unnamed and uncounted).
        others = {state: n for state, n in by_state.items() if state != "differs"}
        left = sum(others.values()) if by_state else max(unverified - mismatching, 0)
        listed, names, by_state = bool(names), [n for n in names if n not in differ], others
        unlisted = left - len(names)
        if listed and not names and left > 0:
            states = list(by_state)
            why = _STATE_WORDS.get(states[0], "not verified") if len(states) == 1 else "not verified"
            parts.append(f"{why}: {_count(left, 'other table')}")
    if again in names:      # its re-check says it (P-12): one table fewer listed, and fewer to list
        names.remove(again)
    if names:
        states = list(by_state)
        why = _STATE_WORDS.get(states[0], "not verified") if len(states) == 1 else "not verified"
        purge = verify.get("purge") if isinstance(verify.get("purge"), dict) else {}
        purged = {str(t) for t in purge.get("tables") or []}
        more = f" … and {unlisted} more" if unlisted > 0 else ""
        purged_names = [n for n in names if n in purged]
        rest = [n for n in names if n not in purged]
        if purged_names and not rest and not more:
            parts.append(f"{PURGE_WORDS}: {', '.join(names)}")
        elif purged_names and rest:
            # Mixed (batch B's review, B-C9): the purged tables apart, after the others, which keep
            # their state's words (the list's more are theirs: the purge names its own tables).
            parts.append(f"{why}: {', '.join(rest)}{more}")
            parts.append(f"{PURGE_WORDS}: {', '.join(purged_names)}")
        else:
            if purged and why == _STATE_WORDS["not_verified_since_reset"]:
                why = "not verified"       # the listed ones purged, more not listed: either
            parts.append(f"{why}: {', '.join(names)}{more}")
    return parts


def _parse_moment(value: Any) -> Optional[datetime]:
    try:
        moment = datetime.fromisoformat(value) if isinstance(value, str) and value else None
    except ValueError:
        return None
    return moment.replace(tzinfo=timezone.utc) if moment is not None and moment.tzinfo is None else moment


def _headroom_text(report: StatusReport) -> str:
    if report.doc.get("frozen_at"):
        # Nothing is applied any more, so nothing is lost when Kinesis drops the records: a
        # countdown here would only push towards starting replication (the JSON keeps the figures).
        return "n/a: replication is frozen"
    if report.retention is None:
        return "unknown (Kinesis retention not read yet)"
    # In hours, the AWS and configuration unit (STYLE rule 4): `168h`, not `7d`.
    retention = f"{int(report.retention.total_seconds() // 3600)}h"
    if not report.headroom:
        return f"no open shard (retention {retention})"
    remaining = report.headroom[0].remaining.total_seconds()
    if remaining <= 0:
        return f"EXPIRED {format_duration(-remaining)} ago (retention {retention})"
    # "until", not "before": the retention in hours keeps the row on one line (76 columns).
    return f"{format_duration(remaining)} until unapplied changes expire (retention {retention})"


def _heading(text: str, *, color: bool) -> list[str]:
    """A ``--verbose`` subsection's heading after one blank line: ``  Kinesis shards:``, its colon
    and its place marking it (V2-05), bold with ``color`` (a long screen is read by its headings)."""
    return ["", "  " + paint(f"{text}:", "bold", enabled=color)]


def _verbose(report: StatusReport, *, color: bool = False) -> list[str]:
    doc, now = report.doc, report.now
    # Kinesis's: "behind" is how far the replicator's reading of each is (the Lag row is the
    # canary's). The time left is the Safety margin row's alone, the least of the shards' (the
    # hands-on re-test, Q-65). How many are active is said once, in the heading (G07).
    shards = doc.get("shards") or {}
    lines = _heading(f"Kinesis shards ({shards.get('active', 0)} of {shards.get('total', 0)} active)", color=color)
    lag = (doc.get("lag") or {}).get("shard_millis_behind") or {}
    frozen = bool(doc.get("frozen_at"))
    for shard_id, state in sorted(report.shards.items()):
        if state.closed:
            where = "closed (fully consumed)"
        elif not state.consumed and state.parent_shard_ids and any(
                p in report.shards and not report.shards[p].closed for p in state.parent_shard_ids):
            where = "waiting for parent"
        elif not frozen and not doc["process"].get("alive"):
            # The replicator's last figure, from before it stopped: "behind 0.0s" read as all
            # applied.
            where = RUN_DOWN
        else:
            behind = None if frozen else lag.get(shard_id)      # its figure from before the freeze
            where = f"behind {seconds_text(behind / 1000)}" if behind is not None else "open"
        arrival = _when(state.last_arrival_at, now)
        line = f"    {padded(shard_id, 22)}{where}"
        if arrival and cells(f"{line} · last record {arrival}") <= WIDTH:
            lines.append(f"{line} · last record {arrival}")      # one line each when it fits (G07)
        else:
            lines.append(line)
            if arrival:
                lines.append(f"    {'':<22}last record {arrival}")
    tables = (doc.get("tables") or {}).get("listed") or []
    if tables:
        shown = [e for e in tables if e["classification"] != "excluded"]
        excluded = [e for e in tables if e["classification"] == "excluded"]
        at_init = [e["table"] for e in excluded if (e["warnings"] or [""])[0].startswith(EXCLUDED_AT_INIT)]
        by_policy = [e["table"] for e in excluded if (e["warnings"] or [""])[-1].startswith("excluded: ")
                     and e["table"] not in at_init]
        configured = [e["table"] for e in excluded if e["table"] not in at_init and e["table"] not in by_policy]
        lines += _heading("Tables that are not plainly ok", color=color)
        # Aligned on the longest name that still leaves room for the longest classification; a longer
        # one puts its classification on a line of its own (_columns). In cells: a Hangul name too.
        said = [_said(e) for e in shown]
        longest = max((cells(word) for word, _ in said), default=0)
        width = max([32, *(cells(e["table"]) + 2 for e in shown if 4 + cells(e["table"]) + 2 + longest <= WIDTH)])
        for entry, (word, note) in zip(shown, said):
            lines += _columns(entry["table"], word, width)
            if note:
                lines += _wrap(note, WIDTH, initial_indent="      ", subsequent_indent="      ")
        # Left out: counted, not one line each (29 lines buried the rest); dfr status --tables gives the
        # reasons. The rule named is the one that applies (the hands-on re-test, P-12 (2)).
        for text in (*excluded_on_purpose(configured, report.exclude_tables, report.include_schemas),
                     *(f"{len(names)} {why}: " + ", ".join(names) for names, why in (
                         (at_init, "excluded at init (--exclude-unsupported-tables)"),
                         (by_policy, "excluded while running (mapping.on_infeasible: exclude-table)")) if names)):
            lines += _wrap(text, WIDTH, initial_indent="    ", subsequent_indent="      ")
    details = report.details
    if details.get("holds"):
        lines += _heading("Oldest holds", color=color)
        lines += [line for h in details["holds"] for line in _hold_lines(h, now)]
        lines += _wrap(_FROZEN_HOLDS if frozen else _HOLD_GUIDANCE, WIDTH, initial_indent="      → ",
                       subsequent_indent="        ")
    if details.get("dlq_by_table"):
        lines += _heading("Pending dead letters by table", color=color)
        for dead in details["dlq_by_table"]:
            lines += _columns(dead["table"] or "(unparsed)", str(dead["count"]), 40)
    if details.get("incomplete_tx"):
        lines += _heading("Incomplete transactions", color=color)
        for t in details["incomplete_tx"]:
            lines += _wrap(f"{t['received']}/{t['total']} records · {', '.join(t['tables'])}", WIDTH,
                           initial_indent=f"    {t['tx_id']:<27} ", subsequent_indent=" " * 32)
    aurora = doc.get("aurora") or {}
    # binlog: OFF is said by nothing but its absence (re-test P-6): the heading only with a line under it.
    binlog = aurora.get("binlog") if aurora.get("binlog") != "OFF" else None
    if aurora.get("inactive_slots") or binlog:
        lines += _heading("Target", color=color)
        if aurora.get("inactive_slots"):
            lines += _wrap(f"inactive replication slots: {', '.join(aurora['inactive_slots'])}", WIDTH,
                           initial_indent="    ", subsequent_indent="      ")
        if binlog:
            lines += _wrap(f"binlog: {binlog}", WIDTH, initial_indent="    ", subsequent_indent="      ")
    failing = {name: job for name, job in (doc.get("jobs") or {}).items() if job.get("failures")}
    if failing:
        lines += _heading("Supervisor jobs with failures", color=color)
        lines += [f"    {name:<14}{_count(int(job['failures']), 'failure')} · "
                  f"{job.get('last_error') or 'recovered'}"[:WIDTH]
                  for name, job in sorted(failing.items())]
    return lines


# A listed table's state in the Tables row's words (`… · 2 new`), as dfr status --tables --verbose
# says it (the review's F6: `unmapped-new` there, `new` here).
_LISTED_WORDS = {"unmapped-new": "new"}


def _said(entry: Mapping[str, Any]) -> tuple[str, str]:
    """A listed table's word and the note under it: ``3 warnings`` and none for one with warnings
    only, which ``dfr status --tables --verbose`` lists, counted as it shows them
    (``derive.merged_notes``; one sample of three read as the only one: the hands-on re-test, Q-64),
    else its state with its first reason or warning."""
    warnings = entry.get("warnings") or []
    classification = str(entry.get("classification"))
    if classification == "ok-with-warnings" and warnings:
        return _count(len(merged_notes(warnings)), "warning"), ""
    return _LISTED_WORDS.get(classification, classification), str((entry.get("reasons") or warnings or [""])[0])


def _hold_lines(held: dict[str, Any], now: datetime) -> list[str]:
    """With its constraint: the columns to look up for the other row with the same value."""
    constraint = f" on {held['constraint']}" if held.get("constraint") else ""
    return _wrap(f"{held['table']} pk={held['pk'][:30]}{constraint} since {_when(held['held_since'], now)}", WIDTH,
                 initial_indent="    ", subsequent_indent="      ")


def _columns(left: str, right: str, at: int) -> list[str]:
    """``left`` at indent 4 and ``right`` at column ``4 + at``, or past ``left`` when it is longer;
    ``right`` on a line of its own at indent 6 when both do not fit 76 columns (a long table name)."""
    column = max(at, cells(left) + 2)
    if 4 + column + cells(right) <= WIDTH:
        return [f"    {padded(left, column)}{right}"]
    return [f"    {left}", f"      {right}"]


def _command_json(command: Command) -> dict[str, str]:
    return {"text": shown(command.text), "where": command.where}


def to_json(report: StatusReport) -> dict[str, Any]:
    """The documented, versioned form of the same information (21-6; design §9.3)."""
    doc = report.doc
    shards = []
    by_shard = {h.shard_id: h for h in report.headroom}
    lag = (doc.get("lag") or {}).get("shard_millis_behind") or {}
    for shard_id, state in sorted(report.shards.items()):
        left = by_shard.get(shard_id)
        shards.append({
            "shard_id": shard_id, "closed": state.closed, "parents": list(state.parent_shard_ids),
            "sequence_number": state.sequence_number,
            "last_arrival_at": state.last_arrival_at.isoformat() if state.last_arrival_at else None,
            "caught_up_at": state.caught_up_at.isoformat() if state.caught_up_at else None,
            "headroom_seconds": left.remaining.total_seconds() if left else None,
            "millis_behind": lag.get(shard_id),
        })
    keep = ("process", "frozen_at", "frozen_by", "frozen_reason", "cutback", "lag", "throughput", "counts", "tables",
            "verify", "stream", "retention", "headroom", "ledger", "invariants", "aurora", "dry_run", "sentinel",
            "sentinel_detail", "cache", "jobs", "resync", "return_to_dsql", "baseline", "notifications", "service",
            "last_run", "target")
    header = json_header(command="status", config=report.config_label, exit_code=report.exit_code)
    result: dict[str, Any] = {
        "schema_version": STATUS_SCHEMA_VERSION,
        "generated_at": report.now.isoformat(),
        "config": report.config_label,
        "replicator_version": __version__,
        "replicator_build": header["replicator_build"],
        "verdict": report.assessment.verdict.value,
        "headline": headline(report),
        "exit_code": report.exit_code,
        # On a database others use, the owner's notes and no command on it, as the screen (F-2).
        "reasons": [{"verdict": r.verdict.value, "code": r.code, "message": r.message,
                     "action": action_for(r.code, doc, existing=report.existing),
                     "note": action_for(r.code, doc, existing=report.existing),
                     "commands": [_command_json(c) for c in commands_for(r.code, doc, existing=report.existing)]}
                    for r in report.assessment.reasons],
        **{key: doc.get(key) for key in keep},
        # The commands in progress and the rows left over (D8): only when there is one.
        **({"in_progress": doc["in_progress"]} if doc.get("in_progress") else {}),
    }
    verify = doc.get("verify")
    if isinstance(verify, dict) and "mismatching_unwritten" in verify:
        # The screen's alone (canonical 4's claim, ``_never_wrote``): the schema does not change.
        result["verify"] = {key: value for key, value in verify.items() if key != "mismatching_unwritten"}
    # "config" is the configuration's label: what the replicator loaded, and what changed since, is
    # this.
    result["configuration"] = doc.get("config")
    result["shards"] = {**doc["shards"], "list": shards}
    if report.details:
        result["details"] = report.details
    return result


# --------------------------------------------------------------------------- the target out of reach


def read_copy(cfg: ReplicatorConfig, directory: Optional[Path] = None) -> Optional[dict[str, Any]]:
    """The replicator's last status document, from its copy in the state directory
    (``jobs._write_copy``); None when there is none or it cannot be read."""
    folder = directory or state_dir()
    path = status_copy_path(cfg, {"DFR_STATE_DIR": str(folder)})
    try:
        value = json.loads(path.read_text(encoding="utf-8")) if path is not None else None
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) and value.get("version") == 1 else None


def _last_seen(copy: Optional[dict[str, Any]], now: datetime) -> Optional[dict[str, Any]]:
    """What the replicator last saw, from its copy: the JSON's ``last_seen`` and the screen's
    lines."""
    if copy is None:
        return None
    lag, counts = copy.get("lag") or {}, copy.get("counts") or {}
    return {"updated_at": copy.get("updated_at"), "verdict": (copy.get("verdict") or {}).get("state"),
            "codes": [r.get("code") for r in (copy.get("verdict") or {}).get("reasons") or []],
            "canary_seconds": lag.get("canary_seconds"), "max_millis_behind": lag.get("max_millis_behind"),
            "hold": counts.get("hold"), "dlq_pending": counts.get("dlq_pending"),
            "headroom_seconds": (copy.get("headroom") or {}).get("seconds")}


def _seen_text(seen: dict[str, Any], now: datetime) -> str:
    """``14:31 UTC (31s ago): lag 1.8s · 0 held · 0 dead letters``, each item whole on a line."""
    lag = seen.get("canary_seconds")
    if lag is None and seen.get("max_millis_behind") is not None:
        lag = seen["max_millis_behind"] / 1000
    parts = [f"lag {seconds_text(lag)}" if lag is not None else None,
             f"{int(seen.get('hold') or 0):,} held", _plural(int(seen.get("dlq_pending") or 0), "dead letter")]
    return f"{_when(seen.get('updated_at'), now) or '?'}: " + _items([p for p in parts if p])


# The target out of reach (F57), by what did not answer (TargetUnavailable.origin, which
# target/credentials.py sets): the target; Secrets Manager, for its secret; or the host's own AWS
# credentials (the instance metadata service), which the secret's read and an IAM token both need.
# The first line said "the target does not answer: status cannot read _dfr_meta" for each, and the
# error's own remedy was dropped (the 2026-12-07 output review, finding S8). For each: the first
# line, the next: note, and what the replicator retries (the --verbose Service row).
TARGET_OUT = "the target does not answer: status cannot read the replication state"
TARGET_NOTE = "the replicator retries the target without a limit; if it stays out of reach, see what it logs"
SECRET_OUT = f"{ORIGIN_SUBJECT[SECRETS_MANAGER]}: status cannot read the target's credentials"
SECRET_NOTE = ("the replicator retries it without a limit; if it lasts, check the network path to Secrets Manager "
               "and the instance metadata service, and see what it logs")
HOST_OUT = f"{ORIGIN_SUBJECT[HOST_CREDENTIALS]}: status cannot sign in to the target"
HOST_NOTE = ("the replicator retries them without a limit; if it lasts, check the instance metadata service and "
             "the host's instance role, and see what it logs")
_OUT: dict[Optional[str], tuple[str, str, str]] = {
    None: (TARGET_OUT, TARGET_NOTE, "the target"),
    SECRETS_MANAGER: (SECRET_OUT, SECRET_NOTE, "Secrets Manager"),
    HOST_CREDENTIALS: (HOST_OUT, HOST_NOTE, "the AWS credentials"),
}
# Line 1 within 76 cells (the long forms pass it with UNAVAILABLE), and the one next: of each: the
# replicator retries without a limit, so the step is to see what it logs (G07's skeleton).
_OUT_SHORT: dict[Optional[str], str] = {None: "the target does not answer",
                                        SECRETS_MANAGER: ORIGIN_SUBJECT[SECRETS_MANAGER],
                                        HOST_CREDENTIALS: ORIGIN_SUBJECT[HOST_CREDENTIALS]}
UNAVAILABLE_STEP = "see the errors the replicator logs while it retries"


def _origin(err: ReplicatorError) -> Optional[str]:
    """What did not answer: ``TargetUnavailable.origin``; None for the target itself, or for a
    word this version does not know."""
    origin = getattr(err, "origin", None)
    return origin if origin in _OUT else None


def _unavailable_said(err: ReplicatorError) -> str:
    """Line 1's state when the target (or what signs in to it) does not answer (``render_unavailable``)."""
    origin = _origin(err)
    return _pick(UNAVAILABLE, [_OUT[origin][0], _OUT_SHORT[origin]])


def _not_yet_said(err: host_state.NotYet) -> str:
    """Line 1's state of a "not yet" screen (``render_not_yet``): the state, cut when it does not fit."""
    return _pick(UNAVAILABLE, [err.state, *([cut] if (cut := _cut(err.state)) else [])])


def _line_one(report: StatusReport, *, color: bool = False, said: Optional[str] = None) -> str:
    """Line 1 of ``report`` (``status_line``), recorded as this command's said: the activity list's
    row says the verdict (G09). ``render`` prints it; --json, which prints no line 1, records it
    alone (``_record_line_one``)."""
    said = said if said is not None else screen_state(report, verbose=False)[0]
    return status_line(report.assessment.verdict.value, said, role=_verdict_role(report), color=color)


def _record_line_one(found: Union[StatusReport, host_state.NotYet, ReplicatorError]) -> None:
    """--json's record of what line 1 would say (G09: ``status --json`` lists ``DEGRADED`` in
    ``dfr logs --activity``, not ``exit 1``), printed nowhere: a report's verdict and state, a
    "not yet" state (without the Kinesis deadline its screen may read), or the target out of reach."""
    if isinstance(found, StatusReport):
        _line_one(found)
    elif isinstance(found, host_state.NotYet):
        status_line(UNAVAILABLE, _not_yet_said(found))
    else:
        status_line(UNAVAILABLE, _unavailable_said(found))


def _secret_name(cfg: Optional[ReplicatorConfig]) -> Optional[str]:
    """``dsql-migrator/app-original-AbCdEf (ap-northeast-2)``: the target's secret by its short
    name and Region, for the cause line when its read did not answer; None without a secret."""
    arn = getattr(getattr(getattr(cfg, "target", None), "credentials", None), "secret_arn", None)
    if not isinstance(arn, str) or ":secret:" not in arn:
        return None
    parts = arn.split(":")
    return f"{arn.split(':secret:', 1)[1]} ({parts[3] if len(parts) > 3 and parts[3] else '?'})"


def render_unavailable(err: ReplicatorError, *, config_label: str, now: datetime, copy: Optional[dict[str, Any]],
                       unit: Optional[systemd.UnitState], verbose: bool = False, color: bool = False,
                       cfg: Optional[ReplicatorConfig] = None) -> str:
    """The target does not answer (F57): line 1 says what did not answer (the target, Secrets
    Manager or the host's AWS credentials: ``_origin``; S8), a ✗ row what that read said, and next:
    the errors the replicator logs while it retries. ``--verbose`` adds the service, what it last
    saw (its copy on this host: ``Last seen``, the JSON's ``last_seen``) and the safety margin it
    saw. Exit 3. ``cfg`` names the secret on the row."""
    lines = _title(config_label, color=color) if config_label != HOST_CONFIG else []
    origin = _origin(err)
    retried = _OUT[origin][2]
    lines.append(status_line(UNAVAILABLE, _unavailable_said(err), role="fail", color=color))
    why = (err.why or "").splitlines()
    secret = _secret_name(cfg) if origin is not None else None
    what = f"secret {secret}" if secret else err.what
    lines.append(blocker_row(redact(f"{what}: {why[0]}" if why else what) + f" ({when(now, now, ago=False)})",
                             color=color))
    if verbose:
        seen = _last_seen(copy, now)
        service = systemd.describe(unit, now) if unit is not None and unit.load == "loaded" else "not known"
        if unit is not None and unit.active == "active":
            service += " · " + _items([f"the replicator retries {retried}"])
        lines += ["", *_row("Service", service),
                  *_row("Last seen", _seen_text(seen, now) if seen
                        else "no copy of the replicator's status on this host")]
        headroom = seen.get("headroom_seconds") if seen else None
        if headroom is not None:
            lines += _row("Safety margin", f"{format_duration(headroom)} until unapplied changes expire, as of "
                                           f"{_when(seen.get('updated_at'), now) or '?'}")
    lines += ["", *next_block(UNAVAILABLE_STEP, logs_command(errors=True), color=color)]
    return "\n".join(lines)


def unavailable_json(err: ReplicatorError, *, config_label: str, now: datetime,
                     copy: Optional[dict[str, Any]]) -> dict[str, Any]:
    """The error document, with what the replicator last saw (F57)."""
    document = error_json(err, command="status", config=config_label)
    return {**document, "exit_code": int(StatusExitCode.UNAVAILABLE), "last_seen": _last_seen(copy, now)}


# status's JSON words before the clone (S15): the shared error (host_state.no_clone) with its own
# tail. The screen says host_state.NO_CLONE_STATE (STYLE rule 1).
NO_CLONE_WHAT = f"{host_state.NO_CLONE}: nothing replicates, no target to read"
# Before the access to a database that exists now (batch F): host_state.NO_ACCESS_STATE on the screen.
NO_ACCESS_WHAT = f"{host_state.NO_ACCESS}: nothing replicates"


def render_not_yet(err: host_state.NotYet, *, config_label: str, verbose: bool = False,
                   color: bool = False, deadline: Optional[datetime] = None) -> str:
    """A "not yet" screen (STYLE rule 1; G05, G07): ``UNAVAILABLE  not yet: …`` (exit 3, the
    verdict word stays, bold with no hue), the error's ✗ rows (``rows``, a fact that blocks), then
    its next step, dfr's own (``NotYet.next_lines``): the preparation, the clone's script, or ``dfr
    start``. The why's lines (what makes the clone, the files, the schema numbers) with ``--verbose``
    only. ``deadline``: before the first start (``NOT_STARTED``), when the records it reads begin to
    expire from Kinesis, which closes next:'s label (``start_deadline``). The title with
    ``--verbose`` before the clone (G05) and for a configuration other than the service's; none
    once the clone is there (G07). The 2026-12-07 hands-on test ran status after the preparation:
    it tried the target and said the instance profile could not read the secret, when only the
    clone was missing."""
    started = _first_start(err)                 # for the deadline only
    # Once the clone is there (NotStarted: not started, an older _dfr_meta, a recorded drop) no
    # title, with --verbose too (G07-status-before-start); before it the title with --verbose (G05).
    after_clone = isinstance(err, host_state.NotStarted)
    lines = (_title(config_label, color=color) if config_label != HOST_CONFIG or (verbose and not after_clone)
             else [])
    said = _not_yet_said(err)
    lines.append(status_line(UNAVAILABLE, said, role="planned", color=color))
    rows = list(getattr(err, "rows", ()))
    if said != err.state and (rest := _rest_of(err.state, said)) != err.state and rest not in rows:
        rows.insert(0, rest)            # what the shortened line 1 left off (the CDC stream FAILED)
    lines += [blocker_row(row, color=color) for row in rows]
    for line in (err.why or "").splitlines() if verbose else ():
        lines += _wrap(line, WIDTH, initial_indent="  ", subsequent_indent="    ")
    if started and deadline is not None:
        # The one deadline rule's label (conventions §3: a deadline closes it), as bare dfr and
        # check say it (host_state.start_label).
        nexts = next_block(host_state.start_label(deadline), err.commands[0], color=color)
    else:
        nexts = err.next_lines(width=WIDTH, color=color)
    return "\n".join([*lines, *(["", *nexts] if nexts else [])])


def clone_running(missing: host_state.NotYet, *, config_label: str, directory: Optional[Path],
                  now: datetime) -> host_state.NotYet:
    """Bare dfr's state while the clone's script may still run (G05's decision B; the 2026-12-19
    retest, 26): fetched within the hour, as dfr alone reads it (``next_cmd.clone_fetched_at``,
    after a teardown's host part as dfr does: ``since``), it is ``waiting: the clone's script may
    still run (fetched 12m ago)`` with dfr's next:, ``if the clone script stopped, run it again in
    that shell``; exit 3 as before. Only for the clone's own step (the AWS side is there): a
    preparation not done, a teardown's record or an AWS read that did not answer keeps its screen.
    A watch reads it at each frame (the age moves); only the activity log and the state directory
    are read."""
    from . import next_cmd                 # lazy: next_cmd imports this module

    if missing.code != host_state.NoClone.code or missing.action not in (host_state.NO_CLONE_ACTION,
                                                                         host_state.REHEARSAL_NO_CLONE_ACTION):
        return missing
    path = str(missing.config_path or config_label)
    ctx = next_cmd._Context(config_path=path, service=os.path.abspath(path) == host_state.HOST_CONFIG, now=now,
                            probes=None, settings=activity.current)     # type: ignore[arg-type]
    try:
        record = host_state.current_teardown(Path(directory) if directory is not None else state_dir(),
                                             config_path=path, settings=ctx.settings)
    except (ReplicatorError, OSError):
        return missing
    ctx.since = record.host_done_at if record is not None else None
    fetched = next_cmd.clone_fetched_at(ctx)
    if fetched is None:
        return missing
    age = format_duration(max(0, int((now - fetched).total_seconds())))
    state = f"waiting: {next_cmd.CLONE_WAITING} (fetched {age} ago)"
    waiting = host_state.NoClone(state, why=missing.why, action=next_cmd.CLONE_AGAIN, commands=missing.commands)
    waiting.state, waiting.config_path, waiting.rows = state, missing.config_path, missing.rows
    if missing.block:                       # the admin shell's tools are old: dfr's one block, its label
        waiting.block, waiting.block_note = missing.block, next_cmd.CLONE_AGAIN
    return waiting


def _first_start(err: host_state.NotYet) -> bool:
    """``_dfr_meta`` missing after the clone, the next step ``dfr start`` (``host_state.not_started``):
    not a recorded drop, an older store or a rehearsal's init."""
    return (isinstance(err, host_state.NotStarted) and err.state in (host_state.NOT_STARTED,
                                                                      host_state.NOT_STARTED_TARGET)
            and bool(err.commands) and err.commands[0].text == "dfr start")


def start_deadline(cfg: ReplicatorConfig, aws: Any) -> Optional[datetime]:
    """When the records the first start reads begin to expire from Kinesis, by the one rule bare
    dfr and check use (``host_state.start_deadline``: the stream's floor, its creation or
    ``baseline.cutover_at`` when later, plus its retention, less the clock margin). One
    DescribeStreamSummary, in a daemon thread capped at ``host_state.AWS_READ_SECONDS``; None when
    it cannot be told (no client, an error, no answer)."""
    arn = getattr(getattr(cfg, "source", None), "kinesis_stream_arn", None)
    if aws is None or not arn:
        return None
    found: dict[str, Any] = {}

    def read() -> None:
        try:
            found["info"] = aws.kinesis_stream(arn)
        except BaseException:  # noqa: BLE001 - no deadline then: the label is "start replication"
            pass

    reading = threading.Thread(target=read, name="dfr-status-kinesis", daemon=True)
    reading.start()
    reading.join(host_state.AWS_READ_SECONDS)
    info = found.get("info")
    if info is None:
        return None
    try:
        return host_state.start_deadline(cfg.baseline.cutover_at, info.created_at, info.retention_hours)
    except Exception:  # noqa: BLE001 - None, an odd answer: no deadline
        return None


# --------------------------------------------------------------------------- command


# The watch's redraw in place (V2-14): the cursor home, each line cleared before its text (a line
# that fills the width keeps its last character: the terminal's pending wrap), then the rest of
# the screen below the frame cleared. No full-screen clear, which flickers over slow links.
HOME, ERASE_LINE, ERASE_DOWN = "\x1b[H", "\x1b[K", "\x1b[J"
# The rows a frame leaves free under it: the blank line, the footer, the cursor's line and one to spare.
WATCH_SPARE_ROWS = 4


def redraw(text: str) -> str:
    """``text`` as one frame drawn over the last: ``ESC[H``, then ``ESC[K`` and each line, then
    ``ESC[J``."""
    return HOME + "".join(f"{ERASE_LINE}{line}\n" for line in text.split("\n")) + ERASE_DOWN


def terminal_room(out: TextIO) -> Optional[tuple[int, int]]:
    """The rows and columns a watch's frame may take on ``out``'s terminal: its rows less
    ``WATCH_SPARE_ROWS``, and its columns; None when it cannot be read."""
    try:
        size = os.get_terminal_size(out.fileno())
    except (AttributeError, ValueError, OSError):
        return None
    return max(1, size.lines - WATCH_SPARE_ROWS), max(1, size.columns)


def screen_rows(out: TextIO) -> int:
    """The rows of ``out``'s terminal, 0 when they cannot be read: the first frame scrolls what
    the screen holds into the scrollback before it goes home (the hands-on re-test, P-8: it drew
    over the prompt and the output above it)."""
    try:
        return os.get_terminal_size(out.fileno()).lines
    except (AttributeError, ValueError, OSError):
        return 0


def config_stamps(path: str, environ: Optional[Mapping[str, str]] = None) -> dict[str, Optional[float]]:
    """The modification times of the configuration's files (qw18 of the 2026-12-09 CLI benchmark):
    the main file, its ``<stem>.d`` and each ``*.yaml`` in it (None for one that is not there),
    and the environment file this process read (``DFR_ENV_FILE``, as ``envfile.load`` reads it:
    the wrapper's /etc/dsql-fallback-replicator/env), a layer the watch keeps too (A-C4 of batch
    A's review). A stat each, nothing read: a watch compares them at every refresh."""
    from .. import envfile

    main = Path(path)
    directory = drop_in_dir(main)
    named = (os.environ if environ is None else environ).get(envfile.ENV_FILE_ENV)
    found: dict[str, Optional[float]] = {}
    for item in (main, directory, *([Path(named)] if named else [])):
        try:
            found[str(item)] = item.stat().st_mtime
        except OSError:
            found[str(item)] = None
    try:
        entries = sorted(os.scandir(directory), key=lambda entry: entry.name)
    except OSError:
        entries = []
    for entry in entries:
        if entry.name.endswith(".yaml") and not entry.name.startswith("."):
            try:
                found[entry.path] = entry.stat(follow_symlinks=False).st_mtime
            except OSError:
                found[entry.path] = None
    return found


def config_changed_line(stamps: dict[str, Optional[float]], now: datetime) -> str:
    """``  ! the configuration changed at 05:21 UTC: run it again to read it``: a watch keeps the
    configuration it loaded, so a change made meanwhile (dfr config set, an edited drop-in) is
    said, with the newest change's time (``output.when``)."""
    newest = max((stamp for stamp in stamps.values() if stamp is not None), default=None)
    at = when(datetime.fromtimestamp(newest, timezone.utc), now, ago=False) if newest is not None else None
    moment = (f"on {at}" if "-" in at else f"at {at}") if at else "meanwhile"
    return f"  ! the configuration changed {moment}: run it again to read it"


def watch_footer(moment: datetime, watch: float) -> str:
    """``  read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit``: the moment of this refresh's
    read, so that a watch shows it is alive (the 2026-12-07 output review, finding S18: READY's
    screen had no time, and refreshes looked the same). With its seconds: a refresh every few
    seconds changes nothing else on the line."""
    return f"  read {moment.astimezone(timezone.utc):%H:%M:%S} UTC · refreshes every {watch:g}s · Ctrl-C to exit"


def watch_reading(moment: datetime, seconds: float) -> str:
    """The footer while a refresh takes longer than ``SLOW_SECONDS`` (other32): ``  read 14:32:10
    UTC · reading again… 3s · Ctrl-C to exit``, the last read's moment kept."""
    return (f"  read {moment.astimezone(timezone.utc):%H:%M:%S} UTC · reading again… "
            f"{format_duration(max(seconds, 0.0))} · Ctrl-C to exit")


# A refresh slower than this shows it in the footer, rewritten each FOOTER_EVERY seconds (other32).
SLOW_SECONDS = 2.0
FOOTER_EVERY = 1.0
UP_LINE = "\x1b[1A"


class SlowFooter:
    """While a refresh runs, the footer of the frame on the screen says so once it has taken
    ``SLOW_SECONDS``, rewritten in place each second (other32 of the 2026-12-09 CLI benchmark;
    STYLE rule 7's live line, in the footer's row): the frame's last line, which ``redraw`` left the
    cursor under. ``stop`` ends it before the next frame is drawn over it. Only for a watch that
    redraws in place on a terminal (``clear_screen``) and has a frame on it."""

    def __init__(self, out: TextIO, moment: datetime, *, color: bool, ticks: Callable[[], float],
                 enabled: bool) -> None:
        self.out, self.moment, self.color, self.ticks = out, moment, color, ticks
        self.enabled = enabled
        self.started = ticks()
        self.shown = False
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    def paint(self) -> None:
        elapsed = self.ticks() - self.started
        if elapsed < SLOW_SECONDS:
            return
        with self._lock:
            if self._stop.is_set():
                return
            self.out.write(UP_LINE + "\r" + ERASE_LINE + quiet(watch_reading(self.moment, elapsed), color=self.color)
                           + "\r\n")
            self.out.flush()
            self.shown = True

    def _run(self) -> None:
        while not self._stop.wait(FOOTER_EVERY if self.shown else max(SLOW_SECONDS / 4, 0.01)):
            try:
                self.paint()
            except (OSError, ValueError):     # the terminal went away: the refresh says the rest
                return

    def __enter__(self) -> SlowFooter:
        if self.enabled:
            self._thread = threading.Thread(target=self._run, name="watch-footer", daemon=True)
            self._thread.start()
        return self

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None

    def __exit__(self, *_: Any) -> None:
        self.stop()


def _deadline_once(found: list[Optional[datetime]], not_yet: host_state.NotYet, cfg: ReplicatorConfig,
                   services: Services) -> Optional[datetime]:
    """``start_deadline`` for the first start's screen, read once a command (a watch keeps it, as it
    keeps the files as they loaded); None for every other not-yet screen."""
    if not _first_start(not_yet):
        return None
    if not found:
        found.append(start_deadline(cfg, getattr(services, "aws", None)))
    return found[0]


def _caching(services: Services) -> Services:
    """``services`` with a resolver that keeps the target's secret for the life of a watch or a
    wait (``target.credentials.CachingResolver``; other32, D23); a stand-in as it is."""
    resolver = getattr(services, "resolver", None)
    if (dataclasses.is_dataclass(services) and isinstance(resolver, CredentialResolver)
            and not isinstance(resolver, CachingResolver)):
        return dataclasses.replace(services, resolver=CachingResolver(resolver))
    return services


def run_status(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO, verbose: bool = False,
               as_json: bool = False, watch: Optional[float] = None, color: bool = False,
               clear_screen: bool = False, appended: bool = False, sleep: Callable[[float], None] = time.sleep,
               now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
               iterations: Optional[int] = None,
               room: Optional[Callable[[], Optional[tuple[int, int]]]] = None, wait: Optional[float] = None,
               err: Optional[TextIO] = None, ticks: Callable[[], float] = time.monotonic) -> int:
    """One screen, or one every ``watch`` seconds; ``wait``: ``--wait``'s timeout in seconds
    (``_wait_ready``), one screen once it ends. The "not yet" states (before the AWS
    preparation, before the clone, before the first start: ``host_state.NotYet``) and the target
    out of reach are screens of their own (exit 3). Another error is raised once, and shown and
    retried under ``--watch``: as a JSON line with ``--json`` (F100).

    Before the clone the AWS step of dfr alone runs once (``host_state.before_clone``, capped at
    ``AWS_READ_SECONDS``; NS1): a watch keeps its first answer as it keeps to the files as they
    loaded, so that no refresh waits on AWS (run it again). Ctrl-C during that read ends the
    command as anywhere else (main(): ``interrupted``). ``_dfr_meta`` missing or older after the
    clone (CRIT-03, ``host_state.not_started``) is read with this command's state directory; its
    schema numbers go to ``--verbose`` and to the JSON document. A target that does not open, or
    has no ``_dfr_meta``, on a host with a teardown recorded says what is left of the teardown, as
    dfr alone (``host_state.taken_down``).

    ``--watch`` on a real terminal (``clear_screen``: ``output.cursor_ok``) redraws each frame in
    place (``redraw``; V2-14), its footer last, the default screen fitted to the terminal's rows
    (``room``, by default ``terminal_room``). The first frame first scrolls the screen up, a
    newline for each of the terminal's rows (``screen_rows``), so that it draws over nothing. On
    a terminal without cursor movement (``appended``: TERM=dumb, an Emacs shell) each frame and
    its footer follow the last after one blank line. In a pipe the frames follow each other as
    they always did.

    A framed watch compares the configuration's files with those it started with at every refresh
    (``config_stamps``, a stat each): once one changed, a line above the footer says when, and to
    run it again (``config_changed_line``), the frame one row shorter while it shows. A pipe and
    ``--json`` are as before.

    A watch and a wait keep the target's secret for their life (``_caching``: Secrets Manager is
    read once, again only after a refused login; other32); each refresh still connects anew. A
    refresh that takes more than ``SLOW_SECONDS`` on a watch that redraws in place says so in the
    footer of the frame on the screen (``SlowFooter``), until the next frame is drawn."""
    if wait is not None or watch is not None:
        services = _caching(services)
    if wait is not None:
        return _wait_ready(cfg, services, config_label=config_label, out=out, verbose=verbose, as_json=as_json,
                           color=color, timeout=wait, sleep=sleep, now=now, err=sys.stderr if err is None else err,
                           ticks=ticks)
    said_to = err                       # the "except ... as err" below unbind err (Python deletes the name)
    code = int(StatusExitCode.UNAVAILABLE)
    count = 0
    framed = watch is not None and not as_json and (clear_screen or appended)
    started = config_stamps(config_label) if framed else {}
    changed: Optional[str] = None
    first: Optional[host_state.NoClone] = None
    access_first: Optional[host_state.NotYet] = None    # the access's step, its AWS read once a watch (F-8 e)
    down: Optional[host_state.TakenDown] = None         # a teardown's state, kept once nothing is left of it
    deadline: list[Optional[datetime]] = []    # before the first start: the Kinesis deadline, read once
    state_dir = getattr(services, "state_dir", None)
    last: Optional[datetime] = None          # the moment of the frame on the screen
    while True:
        count += 1
        moment = now()
        slow = SlowFooter(out, last or moment, color=color, ticks=ticks,
                          enabled=framed and clear_screen and last is not None)
        with slow:                           # its footer until the frame is drawn again
            not_yet: Optional[host_state.NotYet] = None
            report: Optional[StatusReport] = None
            if framed:
                stamps = config_stamps(config_label)
                if changed is not None or stamps != started:
                    changed = config_changed_line(stamps, moment)
            try:
                # The files as they loaded: a watch started before the clone keeps saying so (run it again).
                if host_state.no_clone(cfg, config_label, what=NO_CLONE_WHAT) is not None:
                    if first is None:
                        first = host_state.before_clone(cfg, config_label, aws=getattr(services, "aws", None),
                                                        state_dir=state_dir, what=NO_CLONE_WHAT)
                    # Rendered, never raised again: a watch reuses it; the clone's script's age at each frame.
                    not_yet = first if first is None else clone_running(first, config_label=config_label,
                                                                        directory=state_dir, now=moment)
                if not_yet is None:
                    try:
                        report = _once(cfg, services, config_label=config_label, verbose=verbose, now=moment)
                    except host_state.NotYet as err:     # the target's own guard said it (S15)
                        not_yet = err
                    except ReplicatorError as err:
                        # After a teardown (its host part drops _dfr_meta, its AWS part the access and
                        # the clone): what dfr alone says of it, never the failure's own remedy.
                        if down is None or down.commands:
                            down = host_state.taken_down(cfg, err, config_label, aws=getattr(services, "aws", None),
                                                         state_dir=state_dir)
                        if down is not None:
                            not_yet = down
                        elif isinstance(err, schema.StateStoreVersionError):
                            not_yet = host_state.not_started(err, verbose=verbose or as_json, state_dir=state_dir)
                        # A database that exists now, its access not granted yet (batch F, NC-31). A
                        # watch reads the AWS preparation once, as for the clone: then only the files.
                        elif access_first is not None and host_state.access_step(
                                cfg, err, config_path=config_label, state_dir=state_dir) is not None:
                            not_yet = access_first
                        else:
                            not_yet = host_state.before_access(cfg, err, config_label,
                                                               aws=getattr(services, "aws", None),
                                                               state_dir=state_dir, what=NO_ACCESS_WHAT)
                            access_first = not_yet
                        if not_yet is None:
                            raise
            except TargetUnavailable as err:
                code = int(StatusExitCode.UNAVAILABLE)
                copy = read_copy(cfg, services.state_dir)
                if as_json:
                    _record_line_one(err)
                text = (json.dumps(unavailable_json(err, config_label=config_label, now=moment, copy=copy), default=str,
                                   separators=(",", ":") if watch is not None else None,
                                   indent=None if watch is not None else 2)
                        if as_json else redact(render_unavailable(err, config_label=config_label, now=moment, copy=copy,
                                                                  unit=host_inputs()["unit"], verbose=verbose,
                                                                  color=color, cfg=cfg)))
            except ReplicatorError as err:
                if watch is None:
                    raise
                code = int(StatusExitCode.UNAVAILABLE)
                text = (json.dumps({**error_json(err, command="status", config=config_label), "exit_code": code},
                                   separators=(",", ":"))
                        if as_json else format_error(err, color=color, mask=redact))    # masked as main() masks errors
            else:
                if not_yet is not None:
                    code = int(StatusExitCode.UNAVAILABLE)
                    if as_json:
                        _record_line_one(not_yet)
                    text = (json.dumps({**error_json(not_yet, command="status", config=config_label), "exit_code": code},
                                       default=str, separators=(",", ":") if watch is not None else None,
                                       indent=None if watch is not None else 2)
                            if as_json else render_not_yet(not_yet, config_label=config_label, verbose=verbose,
                                                           color=color, deadline=_deadline_once(
                                                               deadline, not_yet, cfg, services)))
                else:
                    assert report is not None
                    code = report.exit_code
                    # What a Ctrl-C says (G07): replication goes on when this look saw it running.
                    prompt.replication_on = bool((report.doc.get("process") or {}).get("alive"))
                    if as_json:
                        _record_line_one(report)
                    text = (json.dumps(to_json(report), default=str, separators=(",", ":") if watch else None,
                                       indent=None if watch else 2)
                            if as_json else render(report, verbose=verbose, color=color, watch=watch is not None,
                                                   room=_less(room or (lambda: terminal_room(out)), changed)()
                                                   if watch is not None and clear_screen else None))
        last = moment
        if framed:
            text += "\n"            # one blank line between the frame and its footer (G07)
        if framed and changed is not None:
            text += "\n" + marked(changed, color=color)      # a ! row: yellow whole (decision C, 2026-12-20)
        if framed:
            text += "\n" + quiet(watch_footer(moment, watch), color=color)     # one dim span (V2-14)
        if framed and clear_screen:
            out.write(("\n" * screen_rows(out) if count == 1 else "") + redraw(text))
        else:
            out.write(("\n" if framed and count > 1 else "") + text + "\n")
        out.flush()
        if watch is None or (iterations is not None and count >= iterations):
            return code
        try:
            sleep(watch)
        except KeyboardInterrupt:
            # The newline first (R-03: the ^C is on the footer's line), then what Ctrl-C left as it
            # was; the verdict's code, as before. One during a read reaches main(), which says the same.
            prompt.say_watch_stopped(sys.stderr if said_to is None else said_to, color=color)
            return code


# status --wait (D13 of batch B): how often it looks (``wait_ended`` says when it ends).
WAIT_EVERY = 10.0
# The reasons no wait heals: each needs a person's action first (batch B's review, B-UX-8). A
# verdict whose every reason (notes aside) is one of them ends the wait at once, with its screen and
# its next:; so does the sentinel with any other: the replicator stopped after a fatal error and
# does not start again by itself, and nothing else heals without it. Replication down without the
# sentinel stays waited for while systemd may start it again. A reason missing here keeps the wait
# going, as before: waiting is never a wrong answer, only a slow one. Replication stopped on purpose
# waited for up to 24 hours (the live test of 2026-12-25): ``needs_action`` ends it.
WAIT_NEEDS_ACTION = frozenset({"sentinel", "resync_unfinished", "resync_required", "baseline_not_loaded",
                               "target_changed", "infeasible", "stream_failed", "headroom_expired",
                               "dlq_threshold", "columns_not_replicated", "inactive_slots"})


def needs_action(report: StatusReport) -> tuple[str, ...]:
    """The reasons that end ``status --wait`` at once (``WAIT_NEEDS_ACTION``, and replication down
    when nothing starts it again: ``health.stays_stopped``), or () when one of the verdict's reasons
    may still heal by waiting. Tables not compared yet (``not_verified``) keep no other reason
    waiting."""
    codes = [r.code for r in report.assessment.reasons if r.verdict is not Verdict.READY and r.code != "not_verified"]
    if "sentinel" in codes:
        return ("sentinel",)
    if "process_down" in codes and stays_stopped(report.doc):
        return ("process_down",)            # dfr stop, or an exit systemd does not restart: nothing starts it
    return tuple(codes) if codes and all(code in WAIT_NEEDS_ACTION for code in codes) else ()


def _only_unverified(report: StatusReport) -> bool:
    """Nothing is wrong but tables without a verification result (``not_verified``), if any."""
    return all(r.code == "not_verified" for r in _problems(report))


def wait_ended(report: StatusReport) -> bool:
    """Whether ``status --wait`` has reached its goal (decision 2 of 2026-12-18: every table has a
    verification result) or can wait no more: FROZEN; a verdict no wait heals (``needs_action``);
    READY with every table verified; tables unverified with verification off (nothing compares
    them); or nothing left to compare (every unverified table differs, or no pass can record a match
    for it: ``tables_left``). Any other verdict is waited for, as before: a lag, a hold, replication
    restarting."""
    verdict = report.assessment.verdict
    if verdict is Verdict.FROZEN or needs_action(report):
        return True
    verify = _verify(report)
    if not isinstance(verify.get("tables"), int):
        # No figures yet: the replicator's first document, or none with verification off (nothing
        # will).
        return _only_unverified(report) and not _verification_on(report)
    unverified = _number(verify.get("unverified"))
    if not unverified:
        return verdict is Verdict.READY
    return not _verification_on(report) or not tables_left(verify)


def live_forms(report: Optional[StatusReport], said: str, elapsed: float, now: datetime) -> list[str]:
    """``--wait``'s live line after its mark, longest first (conventions §5): ``<doing what>,
    <elapsed>[ of about <estimate>] · safe to Ctrl-C``. Past 76 cells it drops, in this order, the
    Ctrl-C hint, then the estimate, and only then the count of tables that differ (the shorter
    words, which then keep the estimate and the hint again where they fit: each wording tried as
    ``live_line.line_text`` tries its forms, its time measured at its widest: ``live_line.widest``,
    the retest guide check of 2026-12-21); it never cuts a word (G07). ``said``: what it does
    without a report (before the first look, a target that does not answer). While the round holds
    for a re-check it says ``re-checking`` in place of ``comparing tables`` (``_round_words``), with
    the one clock, the wait's: ``re-checking (3 of 7 done, 2 differ), 10m 19s · safe to Ctrl-C``, and
    ``re-checking at 22:03 UTC`` when the line has room for that beside everything else.
    Plain text: ``LiveLine`` paints its time and `` of about`` cyan, the ◌ dim and the count plain
    (``live_line.painted``, decision C of 2026-12-20)."""
    from .live_line import SAFE

    took = format_duration(max(elapsed, 0.0))
    if report is None:
        return [f"{said}, {took}{SAFE}", f"{said}, {took}"]
    timed, full, short, est = _doing(report, elapsed, now)
    # Decision A of 2026-12-20, final, over the retest's 16 (which kept the hint and dropped the
    # estimate and the count of tables that differ first): the hint goes first, then the estimate,
    # and only then are the words made shorter. Line 1 has the count of tables that differ too.
    forms = [f"{what}, {took}{tail}" for what in (full, short) for tail in (f"{est}{SAFE}", est, "")]
    # The re-check's time only where it costs nothing else (A5 of 2026-12-25).
    return list(dict.fromkeys([f"{timed}, {took}{est}{SAFE}", *forms]))


def _round_words(verify: Mapping[str, Any], now: datetime) -> list[str]:
    """What the verification round does, longest first: ``comparing tables``, or ``re-checking at
    22:03 UTC`` and ``re-checking`` while it holds for a re-check (the 2026-12-19 retest, 36 and 47):
    continuous verification looks at a table's differences again only minutes after it found them
    (``ContinuousVerifier.RECHECK_DELAY_SECONDS``), and once no table is left to compare the round
    waits for the last of them, so the count stands still meanwhile. The time says until when (the
    live test of 2026-12-25: five minutes of the same words), while it is known and still to come;
    never a countdown: one clock on the live line, the wait's (a second one that ran down and
    started again for each table read as a restart: the retest of 2026-12-20, 15). A line without
    room for the time takes the short form. --verbose's row names the table, or counts the
    tables."""
    rechecking = verify.get("rechecking")
    if not isinstance(rechecking, dict) or not rechecking.get("table"):
        return ["comparing tables"]
    due = _parse_moment(rechecking.get("recheck_at"))
    if due is not None and due.tzinfo is None:
        due = due.replace(tzinfo=timezone.utc)
    if due is None or due <= now:
        return ["re-checking"]
    return [f"re-checking at {when(due, now, ago=False)}", "re-checking"]


def _doing(report: StatusReport, elapsed: float, now: datetime) -> tuple[str, str, str, str]:
    """What the wait is doing, in line 1's counts and words (``comparing tables (4 of 7 done, 3
    differ)``, or ``re-checking (4 of 7 done, 3 differ)`` while the round holds for a re-check:
    ``_round_words``): the phrase with the re-check's time, without it, without the tables that
    differ, and `` of about <estimate>`` (the whole wait, rounded up: ``eta``) while it compares."""
    verify = _verify(report)
    problems = _problems(report)
    first = problems[0].code if problems else None
    total, left = verify.get("tables"), tables_left(verify)
    verifying = (isinstance(total, int) and left and _verification_on(report)
                 and first in (None, "verify_mismatch", "not_verified"))
    if verifying:
        assert isinstance(total, int)
        k = _differing(verify) if first == "verify_mismatch" else 0
        words, done = _round_words(verify, now), f"({total - left} of {total} done"
        short = f"{words[-1]} {done})"
        counted = f"{done}, {k} {_differ_word(k)})" if k else f"{done})"
        timed, full = f"{words[0]} {counted}", f"{words[-1]} {counted}"
        rest = round_left(report.doc, now)
        est = f" of about {format_duration(eta.rounded(elapsed + rest))}" if rest is not None else ""
        return timed, full, short, est
    if first in (None, "not_verified") and not isinstance(total, int):
        doing = "comparing tables"
    elif first == "starting":
        doing = "waiting for replication to start"
    elif first in ("canary_lag", "shard_behind"):
        doing = "waiting for replication to catch up"
    elif first == "canary_unmeasured":
        doing = "waiting for the first canary"
    elif first == "process_down":
        doing = "waiting for replication to run again"
    else:
        doing = screen_state(report)[0]
    return doing, doing, doing, ""


def _wait_ready(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO, verbose: bool,
                as_json: bool, color: bool, timeout: float, sleep: Callable[[float], None],
                now: Callable[[], datetime], err: TextIO, ticks: Callable[[], float]) -> int:
    """``status --wait``: the verdict every ``WAIT_EVERY`` seconds until every table has a
    verification result (``wait_ended``: READY 0 when a rollback is possible, DEGRADED 1 when a
    table differs) or ``timeout``, then the screen of that moment or the JSON document once; at the
    limit its next: says to wait again. A wait that ended on its own gives ``render`` its seconds:
    line 1 ends with its total from a minute on, where it fits (``(34m 10s)``: ``_with_total``);
    at the limit the total would only repeat --timeout. A terminal's stderr shows the live line
    meanwhile (``live_forms``: ``comparing tables (3 of 7 done), 2m 10s · safe to Ctrl-C``),
    erased before the screen; nothing else goes to stderr. A target that does not answer is
    waited for too; a state no wait heals (no clone, the store not made yet, never started, a
    fallback taken down) ends it on its own
    screen, as status without --wait shows it, and so does a verdict whose every reason needs an
    action first (``needs_action``). Each look sets what a Ctrl-C says (``prompt.replication_on``),
    which main() prints. It reads only, and judges no application write: the rollback's writes
    check does."""
    from .live_line import LiveLine, terminal

    began = ticks()
    said = ["reading the status"]
    seen: list[Optional[StatusReport]] = [None]

    def line() -> list[str]:
        return live_forms(seen[0], said[0], ticks() - began, now())

    report: Optional[StatusReport] = None
    ended = False
    with LiveLine(err, enabled=not as_json and terminal(err), color=color, form=line) as live:
        while True:
            try:
                report = _once(cfg, services, config_label=config_label, verbose=verbose, now=now())
            except TargetUnavailable as lost:
                report, seen[0], said[0] = None, None, "waiting for the target to answer"
                if host_state.taken_down(cfg, lost, config_label, aws=getattr(services, "aws", None),
                                         state_dir=getattr(services, "state_dir", None)) is not None:
                    ended = True            # taken down: it never answers again
                    break
            except Exception:  # noqa: BLE001 - not a verdict: its own screen, below, says what it is
                report = None
                ended = True
                break
            else:
                seen[0] = report
                prompt.replication_on = bool((report.doc.get("process") or {}).get("alive"))
                if wait_ended(report):
                    ended = True
                    break
            live.say(said[0])           # what this look found, at once rather than at the next tick
            left = timeout - (ticks() - began)
            if left <= 0:
                break
            sleep(min(WAIT_EVERY, left))
    if report is None:
        # Its own screen, as status without --wait gives it (the target out of reach: exit 3).
        code = run_status(cfg, services, config_label=config_label, out=out, verbose=verbose, as_json=as_json,
                          color=color, now=now)
    else:
        if as_json:
            _record_line_one(report)
        out.write((json.dumps(to_json(report), default=str, indent=2) if as_json
                   else render(report, verbose=verbose, color=color, waited_out=not ended,
                               took=ticks() - began if ended else None)) + "\n")
        code = report.exit_code
    out.flush()
    return code


def _less(room: Callable[[], Optional[tuple[int, int]]], changed: Optional[str]
          ) -> Callable[[], Optional[tuple[int, int]]]:
    """``room`` one row shorter while the configuration's change line shows under the frame."""
    if changed is None:
        return room

    def fewer() -> Optional[tuple[int, int]]:
        found = room()
        return None if found is None else (max(1, found[0] - 1), found[1])

    return fewer


def _once(cfg: ReplicatorConfig, services: Services, *, config_label: str, verbose: bool,
          now: datetime) -> StatusReport:
    """One look. ``host_state.NotStarted`` once init has passed and replication was never started:
    not yet, as before the init, with the same next step."""
    db = services.open_target(cfg)
    try:
        report = collect(cfg, db, config_label=config_label, now=now, verbose=verbose, **sentinel_inputs(services, cfg),
                         **host_inputs(), check_target=True)
    finally:
        db.close()
    if report.never_started:
        raise host_state.never_started(config_label)
    return report


__all__ = ["ACTIONS", "STATUS_SCHEMA_VERSION", "STEPS", "StatusReport", "clone_running", "collect", "headline",
           "live_forms", "render", "render_not_yet", "render_unavailable", "run_status", "screen_state",
           "seconds_text", "start_deadline", "to_json", "wait_ended"]
