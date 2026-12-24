# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start judgement: whether ``run`` would start, and if not, why and what to do (design D3, D4).

``startup_plan`` is what ``run`` checks before it takes the lease, and what ``dfr run --check``, the
end of ``init`` (as if its record were written), the end of the dry run and the service verbs show.
One judgement, so that when init passes, ``dfr start`` works.

It is read-only: no lease, no checkpoint row, every read ended with a rollback. ``db`` is a
connection as the replicator's account (its own; ``run --check`` and init open one).

The checks, in run's order (a check that cannot be made after an earlier fail is skipped; a
missing ``_dfr_meta`` and a freeze end the plan):

1. ``sentinel``: the crash-loop sentinel (only with ``check_sentinel``; run checks it itself first);
2. ``state_store``: ``_dfr_meta`` missing or at another schema version;
3. ``frozen``: rollback froze replication (run exits 4);
4. ``return_to_dsql`` / 5. ``resync_required``: unfrozen since a rollback and not loaded from DSQL again,
   or the state dropped while frozen (S12: the drop marker, ``host_state``; ``drop_marker`` when it
   cannot be read);
6. ``init_not_passed``: no init passed;
7.–9. ``kinesis_unreachable`` (an outage: could not check), ``kinesis_denied``, ``kinesis_missing``;
   ``kinesis_error`` for any other answer;
10.–12. ``stream_identity``, ``stream_replaced``, ``other_setup``;
13. ``config_not_checked``: the configuration differs from the one init checked (D4: a fail before the
    start, a look after it); 14. ``config_unrecorded``: an init of an earlier version recorded none;
15. ``target_changed`` / 16. ``target_unsure``: the target's identity (D5);
17. ``catalog_empty`` / ``catalog_other_cluster``; 18. ``infeasible``; 19. ``triggers``;
20. ``dlq_threshold``: dead letters at or over the threshold, a resync's left out (D45);
21. ``out_of_retention`` / 22. ``never_read_expired``: a shard past its Kinesis retention;
23. ``declared_trim_horizon``: a declared baseline (a clone) read from the trim horizon;
24. ``start_soon``: under 24 h left before a shard never read can lose records;
25. ``running``: run holds the lease.

The runbook's "Why replication does not start" is keyed by these codes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Optional, Union

from .apply import replication
from .apply.applier import DlqThreshold
from .config.digest import changed, section_digests
from .config.model import ReplicatorConfig
from .errors import ConfigError, ReplicatorError
from .exit_codes import ExitCode
from .host import readable_owner
from .meta import checkpoint, cutback_log, dlq, init_record, lease, markers, schema, stream_identity
from .meta.init_record import InitRecord
from .runnable import (
    HOST_CONFIG,
    Command,
    after_config_change,
    check_command,
    config_set,
    config_show,
    dfr,
    init_command,
    logs_command,
    rebuild_after_stream_replaced_commands,
    return_to_dsql_steps,
    run_commands,
    start_commands,
)
from .sentinel import SentinelError, SentinelUnreadable, last_fatal_at
from .sentinel import state_dir as default_state_dir
from .services import Services
from .source import retention as retention_mod
from .source.aws import DENIED, NOT_FOUND, KinesisStreamInfo
from .source.retention import CLOCK_MARGIN, Retention, ShardProgress, lower_bound, stream_floor, with_margin
from .supervisor.gc import get_status
from .supervisor.catalog_refresh import CatalogState, InfeasibleTables, counts, infeasible_commands
from .target import identity as target_identity
from .target import triggers
from .target.db import TargetDb

Mark = Literal["ok", "warn", "fail", "info"]

# Under this much time left a shard never read gets a look: start replication soon (start_soon).
START_SOON = timedelta(hours=24)
# The shard id of a ShardStart that stands for every shard: before the first start no shard is
# recorded yet, and every one is bounded by the stream's floor.
EVERY_SHARD = "*"
# The status document's key (supervisor.jobs.STATUS_KEY): the last run's view of the retention.
_STATUS_KEY = "run"


@dataclass(frozen=True)
class StartupItem:
    mark: Mark
    code: str                              # stable: the module docstring; the runbook's "Why replication does
                                           # not start"
    label: str
    text: str
    why: Optional[str] = None
    note: Optional[str] = None             # prose remedy before the commands
    commands: tuple[Command, ...] = ()
    exit_code: int = ExitCode.CONFIG_ERROR  # what run exits with when this item stops it
    unchecked: bool = False                # an outage: could not check (run --check exits 3)
    error: Optional[BaseException] = field(default=None, compare=False)   # run re-raises it as is
    verbose: bool = False                  # a note shown only with --verbose


@dataclass(frozen=True)
class ShardStart:
    shard_id: str                          # EVERY_SHARD before the first start (no shard is recorded yet)
    position: str                          # "checkpoint" | "reset: oldest" | "reset: <time>" |
                                           # "cutover_at <time>" | "the trim horizon"
    bound: datetime                        # lower bound of the oldest unapplied arrival
    expires_at: datetime                   # bound + retention (with increases) - CLOCK_MARGIN
    never_read: bool = False


@dataclass(frozen=True)
class StartupPlan:
    items: tuple[StartupItem, ...]
    cfg: ReplicatorConfig                  # source.cdc_stream_id filled from the recorded identity
    catalogs: Optional[CatalogState]       # run starts with these (no second load)
    shards: tuple[ShardStart, ...]
    started: bool                          # a shard consumed, or a reset made after the start
    running: Optional[str]                 # readable lease owner while run holds the lease
    frozen: bool
    reads_from: Optional[str]              # fact text
    start_before: Optional[datetime]       # never-read shards only; None after the start
    tables: Optional[dict[str, int]]       # counts of the mapping (catalog_refresh.counts)
    retention_hours: Optional[int] = None
    init_passed_at: Optional[datetime] = None   # INIT_KEY's pass as stored (never as_if_init's); None: none
    dropped: Optional[Any] = None          # the host_state.DropMarker of this target that stands (S12)

    @property
    def blocked(self) -> bool:
        return any(item.mark == "fail" for item in self.items)

    @property
    def exit_code(self) -> int:
        """``run --check``: 4 frozen, 1 a fail, 3 when every fail is an outage (could not check), 0."""
        fails = [item for item in self.items if item.mark == "fail"]
        if any(item.code == "frozen" for item in fails):
            return int(ExitCode.FROZEN)
        if any(not item.unchecked for item in fails):
            return 1
        return 3 if fails else 0

    def error(self) -> Optional[BaseException]:
        """The first fail as run raises it: the item's error when it has one (an outage keeps its
        class and ``counts_as_crash``; the freeze is ``FrozenError``), else a ``ConfigError`` with the
        item's text, note, commands and exit code."""
        for item in self.items:
            if item.mark != "fail":
                continue
            if item.error is not None:
                return item.error
            return ConfigError(item.text, why=item.why, action=item.note, commands=item.commands,
                               exit_code=ExitCode(item.exit_code))
        return None

    def item(self, code: str) -> Optional[StartupItem]:
        return next((item for item in self.items if item.code == code), None)


# ----------------------------------------------------------------------------- what _dfr_meta holds


@dataclass(frozen=True)
class Stored:
    """What ``_dfr_meta`` says, read once by ``read_stored`` (after the schema check)."""

    lease: lease.LeaseState
    marker: Optional[markers.ReturnToDsql]
    init: Optional[InitRecord]
    started: bool
    identity: Optional[stream_identity.StreamIdentity]
    target: Optional[target_identity.IdentityRecord]
    progress: Mapping[str, ShardProgress]
    retention: Mapping[str, Any]           # the last run's view of the retention (the status document)
    dead_letters: int                      # pending, a resync's left out (D45)
    rebaselined_at: Optional[datetime] = None   # the newest rebaselined row (admin resync --all finished)


def read_stored(db: TargetDb) -> Stored:
    """Every record the plan judges, each read ended with a rollback. Writes nothing."""
    state = lease.read_state(db)
    db.rollback()
    marker = markers.return_to_dsql(db)
    db.rollback()
    rebaselined = cutback_log.last(db, markers.REBASELINED, finished=False)
    db.rollback()
    record = init_record.read(db)
    db.rollback()
    started = init_record.replication_started(db)
    identity = stream_identity.read_identity(db)
    db.rollback()
    target = target_identity.load(db)
    db.rollback()
    progress = checkpoint.load_progress(db)
    db.rollback()
    previous = get_status(db, _STATUS_KEY) or {}
    db.rollback()
    pending = dlq.pending_count(db, include_snapshot=False)
    db.rollback()
    seen = previous.get("retention") if isinstance(previous.get("retention"), dict) else {}
    return Stored(state, marker, record, started, identity, target, progress, seen or {}, pending,
                  rebaselined.started_at if rebaselined is not None else None)


# ----------------------------------------------------------------------------- texts


def _utc(moment: datetime, *, seconds: bool = False) -> str:
    """A moment a person reads: ``2026-12-03 04:59 UTC`` (STYLE rule 4; the 2026-12-07 output review,
    finding X10). ``seconds``: for a text a program parses back."""
    utc = moment.astimezone(timezone.utc)
    return f"{utc:%Y-%m-%d %H:%M:%S} UTC" if seconds else f"{utc:%Y-%m-%d %H:%M} UTC"


def _zulu(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _left(delta: timedelta) -> str:
    """``6d 23h``: the two largest units of a time left (``0s`` once past)."""
    total = max(0, int(delta.total_seconds()))
    parts = []
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        amount, total = divmod(total, size)
        if amount:
            parts.append(f"{amount}{unit}")
    return " ".join(parts[:2]) or "0s"


def deadline_note(start_before: datetime, now: datetime) -> str:
    """``start replication before 2026-12-08 04:58 UTC (in 6d 23h)``: the next: note before dfr start."""
    return f"start replication before {_utc(start_before, seconds=False)} (in {_left(start_before - now)})"


def first_start_deadline(cutover_at: Optional[datetime], stream_created_at: Optional[datetime],
                         retention_hours: Optional[int]) -> Optional[datetime]:
    """When the records the first start has to read begin to expire from Kinesis: the stream's
    floor (its creation, or the cut over time's margin, ``stream_floor``) plus its retention, less
    the clock margin; None without the stream's answer. One rule for every screen that gives the
    first start's deadline (dfr, dfr check, init, start, status: G06-check-before-init,
    G02-prepared-not-started): ``host_state.start_deadline``, which bare dfr uses."""
    from .host_state import start_deadline         # lazy: host_state's own imports stay free of this module

    return start_deadline(cutover_at, stream_created_at, retention_hours)


def deadline_label(start_before: Optional[datetime]) -> str:
    """next:'s label before the first start: ``start replication before 2026-12-25 02:47 UTC``
    (the deadline closes the label, conventions §3), or ``start replication`` without one: bare
    dfr's words (``host_state.start_label``)."""
    from .host_state import start_label

    return start_label(start_before)


def tables_text(tables: Mapping[str, int]) -> str:
    """``14 replicated (5 with warnings) · 17 excluded`` (and infeasible, new when there are any):
    the tables with warnings are some of the replicated, in init's mapping item's and status's
    words (re-test Q-47)."""
    warnings = f" ({tables['warnings']} with warnings)" if tables.get("warnings") else ""
    parts = [f"{tables.get('ok', 0) + tables.get('warnings', 0)} replicated{warnings}"]
    if tables.get("infeasible"):
        parts.append(f"{tables['infeasible']} infeasible")
    parts.append(f"{tables.get('excluded', 0)} excluded")
    if tables.get("unmapped_new"):
        parts.append(f"{tables['unmapped_new']} new")
    return " · ".join(parts)


def _no_cut_over_time(base: Any) -> bool:
    """run would read from the trim horizon: no at-timestamp start with a cut over time."""
    return base.start != "at-timestamp" or base.cutover_at is None


def first_reads_from(cfg: ReplicatorConfig) -> Optional[str]:
    """Where run reads first on a target that never replicated (no checkpoint, no reset), in the
    plan's ``reads from`` words: ``5m before cutover_at 2026-12-03 04:59 UTC (baseline.start:
    at-timestamp)``. For init's check phase before ``_dfr_meta`` exists, when the plan stops at the
    state store (re-test Q-42). None for a declared baseline with no cut over time, which run
    refuses (``declared_trim_horizon``): no fact names a place run will not read from."""
    base = cfg.baseline
    if base.mode == "declared" and _no_cut_over_time(base):
        return None
    return f"{_position(cfg, None)} (baseline.start: {base.start})"


def _config_show(key: str) -> Command:
    """``dfr config KEY``: the value and which file sets it (S18)."""
    return config_show(key)


def _config_path(cfg: ReplicatorConfig, given: Optional[Union[Path, str]]) -> str:
    """The configuration file judged: the one given, else this process's last load when it is the
    configuration judged (its target equal), else the service's."""
    if given is not None:
        return str(given)
    try:
        from .config import loader
        last = getattr(loader, "last_loaded", None)
        loaded = last() if last is not None else None
        if loaded is not None and loaded.config.target == cfg.target:
            return str(loaded.path)
    except Exception:  # noqa: BLE001 - only the drop marker and the remedies read it: the service's file then
        pass
    return HOST_CONFIG


def _script_config(path: Optional[str]) -> Optional[str]:
    """``run_command``'s configuration: None for the service's (``./dfr-run clone``)."""
    return None if path is None or path == HOST_CONFIG else path


def _made_by_clone(cfg: ReplicatorConfig) -> bool:
    """``dfr setup clone`` made the target: its drop-in (``config.d/50-clone.yaml``) was loaded, or
    ``target.clone_of`` names the original. The last load of this process counts only when it is the
    configuration judged (its target equal): another one loaded earlier says nothing about this one."""
    if cfg.target.clone_of:
        return True
    try:
        from .config import loader
        last = getattr(loader, "last_loaded", None)
        loaded = last() if last is not None else None
        if loaded is None or loaded.config.target != cfg.target:
            return False
        return any(layer.path.name == "50-clone.yaml" for layer in loaded.drop_ins())
    except Exception:  # noqa: BLE001 - a hint for the remedy only: without it the generic one is given
        return False


# ----------------------------------------------------------------------------- the plan


class _Plan:
    """The items as the checks find them, and what the plan reports besides."""

    def __init__(self, cfg: ReplicatorConfig) -> None:
        self.cfg = cfg
        self.items: list[StartupItem] = []
        self.catalogs: Optional[CatalogState] = None
        self.shards: list[ShardStart] = []
        self.started = False
        self.running: Optional[str] = None
        self.frozen = False
        self.reads_from: Optional[str] = None
        self.start_before: Optional[datetime] = None
        self.tables: Optional[dict[str, int]] = None
        self.retention_hours: Optional[int] = None
        self.init_passed_at: Optional[datetime] = None
        self.dropped: Optional[Any] = None

    def add(self, mark: Mark, code: str, label: str, text: str, **fields: Any) -> None:
        self.items.append(StartupItem(mark, code, label, text, **fields))

    def ok(self, label: str, text: str, code: str) -> None:
        self.add("ok", code, label, text)

    def failed(self, code: str, label: str, error: ReplicatorError, *, unchecked: bool = False,
               commands: Optional[Sequence[Command]] = None, note: Optional[str] = None) -> None:
        """A fail from an error: its texts, its note and commands (or these), and its exit code."""
        cmds = tuple(error.commands if commands is None else commands)
        error.commands = cmds                # run raises the error with the commands the item shows
        self.add("fail", code, label, error.what, why=error.why, note=note if note is not None else error.action,
                 commands=cmds, exit_code=int(error.exit_code), unchecked=unchecked,
                 error=error)

    def plan(self) -> StartupPlan:
        return StartupPlan(items=tuple(self.items), cfg=self.cfg, catalogs=self.catalogs, shards=tuple(self.shards),
                           started=self.started, running=self.running, frozen=self.frozen,
                           reads_from=self.reads_from, start_before=self.start_before, tables=self.tables,
                           retention_hours=self.retention_hours, init_passed_at=self.init_passed_at,
                           dropped=self.dropped)


def startup_plan(cfg: ReplicatorConfig, services: Services, db: TargetDb, *,
                 now: Optional[datetime] = None, kinesis: Optional[KinesisStreamInfo] = None,
                 check_sentinel: bool = True, as_if_init: Optional[InitRecord] = None,
                 config_path: Optional[Union[Path, str]] = None) -> StartupPlan:
    """Whether run would start, item by item, in run's order (the module docstring).

    Read-only: no lease, no checkpoint rows inserted, every read ended with a rollback. ``db``: a
    connection as the replicator's account. ``kinesis``: the stream's summary when the caller has it (init
    read it already); otherwise DescribeStreamSummary is called here. ``check_sentinel``: run checks
    the sentinel itself first. ``as_if_init``: the record the calling init is about to write (FE1):
    the plan judges as if it were in ``_dfr_meta``, so ``init_not_passed``, ``config_not_checked`` and
    ``config_unrecorded`` do not apply, and "an init passed after the unfreeze" holds.
    ``config_path``: the configuration file judged, whose ``50-clone.yaml`` supersedes an earlier
    fallback's drop marker (S12) and whose name the admin shell's scripts carry; default: this
    process's last load of it, else the service's."""
    now = now or datetime.now(timezone.utc)
    configured = cfg                         # the digests are of the configuration as configured
    path = _config_path(cfg, config_path)
    plan = _Plan(cfg)

    if check_sentinel:
        _sentinel(plan, cfg, services)       # a sentinel blocks; the rest is still worth knowing
    if not _state_store(plan, db):
        return plan.plan()
    stored = read_stored(db)
    plan.started = stored.started
    plan.init_passed_at = stored.init.passed_at if stored.init is not None else None
    plan.dropped = _drop_marker(plan, cfg, services, path)
    if stored.lease.frozen_at is not None:
        plan.frozen = True
        error = lease.frozen_error(stored.lease)
        # F13: the when, who and why on the default screen, under a verdict that already says
        # "frozen by rollback"; start's verdict reads them back (start_cmd._FROZEN).
        plan.add("fail", "frozen", "replication", f"{lease.frozen_detail(stored.lease)}; {APPLICATION_WRITES}",
                 note="do not start replication; to return to DSQL, follow its steps (runbook, Returning to DSQL "
                      "after a rollback)",
                 exit_code=int(ExitCode.FROZEN), error=error)
        return plan.plan()
    plan.ok("replication", "not frozen by rollback", "not_frozen")
    record = as_if_init if as_if_init is not None else stored.init
    _return_to_dsql(plan, cfg, stored, record)
    _dropped_frozen(plan, cfg, stored, record)
    if as_if_init is None:
        if stored.init is None:
            plan.add("fail", "init_not_passed", "init", "init has not passed on this target",
                     why="no init has finished without failed items since _dfr_meta was created or reset; "
                         "replication does not start on a setup that was not checked (the migration confirmed "
                         "complete, the baseline, the mapping)",
                     note="run the first init and fix every failed item it lists, then start replication",
                     commands=(init_command(), dfr("start")))
        else:
            when = _utc(stored.init.passed_at, seconds=False) if stored.init.passed_at.year > 1970 else "earlier"
            plan.ok("init", f"passed {'at ' if when != 'earlier' else ''}{when}", "init_passed")

    info = kinesis if kinesis is not None else _kinesis(plan, cfg, services, path)
    if info is not None:
        plan.retention_hours = info.retention_hours
    cfg = _stream_identity(plan, cfg, stored, info)
    plan.cfg = cfg
    if as_if_init is None and stored.init is not None:
        _digests(plan, configured, stored.init, stored.started, stored.lease.held)
    _target(plan, cfg, db, stored)
    _catalogs(plan, cfg, db, stored)
    _dead_letters(plan, cfg, stored)
    _start(plan, cfg, stored, info, now, path)
    if stored.lease.held:
        plan.running = readable_owner(stored.lease.owner_id)
        plan.add("info", "running", "replication", f"running as {plan.running}")
    return plan.plan()


START_WOULD = "dfr start would start replication"
APPLICATION_WRITES = "the application writes to the target now"


def _sentinel(plan: _Plan, cfg: ReplicatorConfig, services: Services) -> None:
    try:
        services.sentinel(cfg).check()
    except SentinelUnreadable as exc:
        plan.add("fail", "sentinel", "restarts", exc.what, why=exc.why,
                 note="whether restarts are suppressed is unknown: run the command as the service user, through "
                      "the dfr wrapper", exit_code=int(ExitCode.SENTINEL), error=exc)
        return
    except SentinelError as exc:
        since = last_fatal_at(exc.why or "")
        plan.add("fail", "sentinel", "restarts", exc.what, why=exc.why,
                 note="the log has the error" + ("" if since else " (from the time above on)")
                      + "; fix it, then let systemd start the replicator again",
                 commands=(logs_command(since=since), *start_commands()),
                 exit_code=int(ExitCode.SENTINEL), error=exc)
        return
    # F17: no "sentinel"; the tool's own name for it, one negation (dfr start clears the restart
    # stop; re-test Q-50).
    plan.ok("restarts", "no restart stop", "no_sentinel")


def _state_store(plan: _Plan, db: TargetDb) -> bool:
    try:
        version = schema.require_current(db)
    except schema.StateStoreVersionError as exc:
        missing = exc.what == "_dfr_meta does not exist on the target"
        newer = "newer than this replicator" in exc.what
        if missing:
            note = "init creates it; then start replication (systemd does not restart the replicator after this)"
            commands: tuple[Command, ...] = (init_command(), dfr("start"))
        elif newer:
            note = ("run the newer replicator version (systemd does not restart the replicator after this); "
                    "downgrading the state store is not supported")
            commands = ()
        else:
            # One way (rank 14 (1) of the 2026-12-09 CLI benchmark; batch C's review, C-2): this is
            # what dfr run --check and the replicator's own "not restarted" notice say after an
            # upgrade.
            note = ("init migrates the state store, one way: an older version cannot read it after; then start "
                    "replication (systemd does not restart the replicator after this)")
            commands = (init_command(), dfr("start"))
        plan.add("fail", "state_store", "_dfr_meta", exc.what, why=exc.why, note=note, commands=commands)
        return False
    plan.ok("_dfr_meta", f"schema version {version}", "state_store_current")
    return True


def _return_to_dsql(plan: _Plan, cfg: ReplicatorConfig, stored: Stored, record: Optional[InitRecord]) -> None:
    """Unfrozen since a rollback and not loaded from DSQL again (D6): the target holds the
    application's writes, and the DSQL changes still in Kinesis would be applied over them."""
    marker = stored.marker
    if marker is None:
        return
    since = _utc(marker.unfrozen_at, seconds=False)
    init_after = record is not None and record.passed_at > marker.unfrozen_at
    if cfg.baseline.mode == "snapshot" and init_after:
        plan.add("warn", "resync_required", "return to DSQL",
                 f"unfrozen at {since}: every table has to be loaded from DSQL again",
                 note="once replication is on, load every table from DSQL",
                 commands=(dfr("admin", "resync", "--all"),))
        return
    plan.add("fail", "return_to_dsql", "return to DSQL",
             f"replication was unfrozen at {since} after a rollback, and the tables were not loaded from DSQL again",
             why="the target holds the application's writes since the rollback; the DSQL changes still in Kinesis "
                 "would be applied over them",
             note="read DSQL from the unfreeze, start replication, load every table again and verify them "
                  "(runbook, Returning to DSQL after a rollback)",
             commands=return_to_dsql_steps(unfrozen_at=_zulu(marker.unfrozen_at)))


def _drop_marker(plan: _Plan, cfg: ReplicatorConfig, services: Services, path: str) -> Optional[Any]:
    """The drop marker of this target that still stands (S12, ``host_state.read_drop_marker``:
    None for another target's, or for one a newer ``50-clone.yaml`` superseded). One that cannot
    be read is a fail: whether the state was dropped while frozen is not known."""
    from . import host_state

    target = cfg.target
    try:
        return host_state.read_drop_marker(services.state_dir or default_state_dir(), host=target.host,
                                           port=target.effective_port, database=target.database, config_path=path)
    except ReplicatorError as exc:
        plan.failed("drop_marker", "state drop", exc)
        return None


def _dropped_frozen(plan: _Plan, cfg: ReplicatorConfig, stored: Stored, record: Optional[InitRecord]) -> None:
    """A drop of this target's state while it was frozen (S12) is read like the return-to-DSQL
    marker (D6), with the drop's time, until ``admin resync --all`` finished after it: the target
    holds the application's writes. A fail unless the baseline is a snapshot and an init passed
    after the drop; then a look. Judged once: the return-to-DSQL marker's item says it already."""
    marker = plan.dropped
    if marker is None or not marker.frozen or stored.marker is not None:
        return
    if stored.rebaselined_at is not None and stored.rebaselined_at > marker.dropped_at:
        return
    since = _utc(marker.dropped_at, seconds=False)
    init_after = record is not None and record.passed_at > marker.dropped_at
    if cfg.baseline.mode == "snapshot" and init_after:
        plan.add("warn", "resync_required", "return to DSQL",
                 f"the state was dropped at {since} while frozen: every table has to be loaded from DSQL again",
                 note="once replication is on, load every table from DSQL",
                 commands=(dfr("admin", "resync", "--all"),))
        return
    plan.add("fail", "return_to_dsql", "return to DSQL",
             f"the replication state was dropped at {since} while frozen by rollback (by {marker.by}), and the "
             "tables were not loaded from DSQL again",
             why="the target holds the application's writes since the rollback; the DSQL changes still in Kinesis "
                 "would be applied over them",
             note="read DSQL from the drop, start replication, load every table again and verify them "
                  "(runbook, Returning to DSQL after a rollback)",
             commands=return_to_dsql_steps(unfrozen_at=_zulu(marker.dropped_at)))


def _kinesis(plan: _Plan, cfg: ReplicatorConfig, services: Services,
             path: Optional[str] = None) -> Optional[KinesisStreamInfo]:
    """DescribeStreamSummary. An outage (throttled, the endpoint out of reach, a timeout) could not
    check; AccessDenied and a missing stream are a "no", exit 2 (every start meets them again)."""
    arn = cfg.source.kinesis_stream_arn
    try:
        info = services.aws.kinesis_stream(arn)
    except ReplicatorError as exc:
        if not exc.counts_as_crash:
            plan.failed("kinesis_unreachable", "Kinesis stream", exc, unchecked=True, commands=(dfr("status"),),
                        note="out of reach, or it limits the calls: try again in a minute; to see how replication "
                             "is doing")
        elif exc.code == DENIED:
            # By the code, not the wording (the 2026-12-07 output review, E4). A denial the
            # preparation cannot fix (an explicit deny) keeps the error's own note, no command.
            plan.failed("kinesis_denied", "Kinesis stream",
                        ConfigError(exc.what, why=exc.why, detail=exc.detail,
                                    action="run the preparation script again: it writes the host's policy "
                                           "(it shows what it creates, then asks)"
                                    if exc.commands else exc.action,
                                    commands=run_commands("prepare", _script_config(path)) if exc.commands else ()))
        elif exc.code == NOT_FOUND:
            plan.failed("kinesis_missing", "Kinesis stream",
                        ConfigError(exc.what, why=exc.why, detail=exc.detail,
                                    action="check source.kinesis_stream_arn: which file sets it",
                                    commands=(_config_show("source.kinesis_stream_arn"),)))
        else:
            plan.failed("kinesis_error", "Kinesis stream", exc)
        return None
    plan.ok("Kinesis stream", f"{arn.rsplit('/', 1)[-1]} {info.status}, retention {info.retention_hours}h",
            "kinesis_ok")
    return info


def _stream_identity(plan: _Plan, cfg: ReplicatorConfig, stored: Stored,
                     info: Optional[KinesisStreamInfo]) -> ReplicatorConfig:
    recorded = stored.identity
    if recorded is None:
        plan.add("fail", "stream_identity", "stream identity", "init has not recorded the stream identity",
                 why="the replicator reads only the Kinesis stream init recorded for this _dfr_meta",
                 note="init records it; then start replication",
                 commands=(init_command(), dfr("start")))
        return cfg
    if cfg.source.cdc_stream_id is None:
        # The file leaves it out: the stream init found and recorded. Not looked up again here:
        # ListStreams is DSQL's API, and replication must start while DSQL is down.
        cfg = cfg.with_cdc_stream(recorded.cdc_stream_id)
    if info is None:
        return cfg
    expected = stream_identity.expected_identity(cfg, info)
    error = (stream_identity.mismatch_error(recorded, expected, existing=cfg.target.existing)
             if cfg.target.existing else stream_identity.mismatch_error(recorded, expected))
    if error is None:
        plan.ok("stream identity", f"{recorded.cdc_stream_id} to {recorded.kinesis_arn.rsplit('/', 1)[-1]}, as init "
                "recorded it", "stream_identity_ok")
        return cfg
    other = recorded.dsql_cluster_id != cfg.source.cluster_id or recorded.target_engine != cfg.target.engine
    if other:
        plan.failed("other_setup", "stream identity", error)
    else:
        plan.failed("stream_replaced", "stream identity", error, commands=rebuild_after_stream_replaced_commands())
    return cfg


def _digests(plan: _Plan, configured: ReplicatorConfig, record: InitRecord, started: bool, running: bool) -> None:
    """D4: the configuration init checked. Before the start a different digest blocks; after it, a look:
    init, then ``dfr restart`` while run runs (the lease is held) or ``dfr start`` while it is stopped
    (``dfr restart`` refuses on a stopped unit)."""
    if not record.digests:
        plan.add("info", "config_unrecorded", "configuration",
                 "init did not record which configuration it checked (an earlier version's init)",
                 note="init records it", commands=(dfr("init"),))
        return
    sections = changed(record.digests, section_digests(configured))
    if not sections:
        plan.ok("configuration", "as init checked it", "config_checked")
        return
    when = _utc(record.passed_at, seconds=False) if record.passed_at.year > 1970 else "earlier"
    text = f"changed since init passed at {when} ({', '.join(sections)})"
    if started:
        note, commands = after_config_change(init_section=True, phase="active" if running else "stopped",
                                             started=True)
        plan.add("warn", "config_not_checked", "configuration", text,
                 why="init has not checked this configuration; the replicator uses it from its next start",
                 note=note, commands=commands)
        return
    plan.add("fail", "config_not_checked", "configuration", text,
             why="init checks a configuration before the first start",
             note="check it again", commands=(init_command(),))


def _target(plan: _Plan, cfg: ReplicatorConfig, db: TargetDb, stored: Stored) -> None:
    """D5: the cluster target.host reaches now against the one the first init recorded."""
    target = cfg.target
    if stored.target is None:
        check = target_identity.compare(None, target_identity.ServerIdentity(None, (), None), host=target.host,
                                        port=target.effective_port, database=target.database)
    else:
        server = target_identity.read_server(db)
        check = target_identity.compare(stored.target, server, host=target.host, port=target.effective_port,
                                        database=target.database)
    command = (_config_show("target.host"),)
    if check.mark == "fail":
        plan.add("fail", check.code, "target", check.text,
                 why="the checkpoints and the baseline belong to the cluster the first init recorded",
                 note="check target.host: which file sets it", commands=command)
    elif check.mark == "warn":
        plan.add("warn", check.code, "target", check.text, note="check target.host: which file sets it",
                 commands=command)
    else:
        plan.add(check.mark, check.code, "target", check.text, verbose=check.mark == "info")


def _catalogs(plan: _Plan, cfg: ReplicatorConfig, db: TargetDb, stored: Stored) -> None:
    state, problems = replication.catalog_state(cfg, db, check_triggers=True, check_infeasible=True)
    plan.catalogs = state
    if state is not None:
        plan.tables = dict(counts(state.mappings))
    started = stored.started
    for problem in problems:
        if isinstance(problem, replication.CatalogCacheEmpty):
            plan.failed("catalog_empty", "mapping", problem, commands=(init_command(), dfr("start")))
        elif isinstance(problem, replication.CatalogOfOtherCluster):
            plan.failed("catalog_other_cluster", "mapping", problem)
        elif isinstance(problem, InfeasibleTables):
            plan.failed("infeasible", "mapping", problem,
                        commands=infeasible_commands(problem.tables, started=started))
        elif isinstance(problem, triggers.TriggerGuardError):
            if stored.marker is not None:
                commands = return_to_dsql_steps(unfrozen_at=_zulu(stored.marker.unfrozen_at))
                note = "the target was unfrozen after a rollback: return to DSQL first"
            else:
                commands = (init_command(), dfr("start"))
                note = "init saves and drops them (a rollback creates them again); then start replication"
            plan.failed("triggers", "triggers",
                        triggers.TriggerGuardError(problem.what, why=problem.why, action=note, commands=commands))
        else:
            plan.failed("mapping", "mapping", problem)
    if state is not None and not problems:
        plan.ok("mapping", tables_text(plan.tables or {}), "mapping_ok")


def _dead_letters(plan: _Plan, cfg: ReplicatorConfig, stored: Stored) -> None:
    threshold = DlqThreshold(cfg.policy.dlq_threshold.count, cfg.policy.dlq_threshold.ratio_1h)
    try:
        replication.check_dlq_at_start(threshold, stored.dead_letters)
    except ConfigError as exc:
        plan.failed("dlq_threshold", "dead letters", exc)
        return
    plan.ok("dead letters", f"{stored.dead_letters} pending (threshold {threshold.count})", "dlq_ok")


def _position(cfg: ReplicatorConfig, shard: Optional[ShardProgress]) -> str:
    """Where a shard starts, as a person reads it; a shard with no checkpoint, with the start
    margin it reads from (``5m before cutover_at …``, ``retention.with_margin``): the start_soon
    item, run --check's facts, the plan's reads_from and run --dry-run all say so."""
    if shard is not None and shard.consumed:
        return "checkpoint"
    if shard is not None and shard.reset_position == checkpoint.TRIM_HORIZON:
        return "reset: oldest"
    if shard is not None and shard.reset_position is not None and shard.reset_at is not None:
        return f"reset: {_utc(shard.reset_at)}"
    base = cfg.baseline
    if base.start == "at-timestamp" and base.cutover_at is not None:
        return with_margin(f"cutover_at {_utc(base.cutover_at)}")
    return "the trim horizon"


def _start(plan: _Plan, cfg: ReplicatorConfig, stored: Stored, info: Optional[KinesisStreamInfo],
           now: datetime, path: Optional[str] = None) -> None:
    """Where run reads from, and until when it can (21–24): run refuses to start once the oldest
    record it has not applied can have expired (``retention.check``, the bound of ``lower_bound``)."""
    base = cfg.baseline
    reset = any(p.reset_position is not None for p in stored.progress.values())
    if base.mode == "declared" and not stored.started and not reset and _no_cut_over_time(base):
        if _made_by_clone(cfg):
            note = ("the clone script writes the pinned cut over time again: run it in the admin shell (it shows "
                    "what it does, then asks), then check the host again")
            commands: tuple[Command, ...] = (*run_commands("clone", _script_config(path)), check_command())
        else:
            note = ("set the time the clone was made (or earlier, but after the migration's last change), "
                    "then check the host again")
            commands = (config_set("baseline.start=at-timestamp", "baseline.cutover_at=<cut over time>"),
                        check_command())
        # target.existing: NC-05 refuses this configuration, so only its words are its own.
        declared = (f"{cfg.target.existing} held DSQL's data at cutover_at" if cfg.target.existing else "a clone")
        plan.add("fail", "declared_trim_horizon", "start",
                 f"the baseline is declared ({declared}) but the replicator would read from the trim horizon "
                 f"(baseline.start: {base.start}, cutover_at {'not set' if base.cutover_at is None else 'set'})",
                 why="it would apply every record from before the cut over again", note=note, commands=commands)
        return
    if info is None:
        return
    seen = stored.retention
    hours = seen.get("hours")
    try:
        before = Retention.from_cache(timedelta(hours=int(hours)) if hours else timedelta(hours=info.retention_hours),
                                      seen.get("increases"))
    except (TypeError, ValueError):
        before = Retention(timedelta(hours=info.retention_hours))
    kept = before.observe(timedelta(hours=info.retention_hours), now)
    floor = stream_floor(stored.identity.kinesis_created_at if stored.identity else info.created_at, base.cutover_at)
    progress = {k: p for k, p in stored.progress.items()}
    shards: list[tuple[Optional[ShardProgress], ShardStart]] = []
    for shard in progress.values():
        if shard.closed:
            continue
        bound = lower_bound(shard, progress, floor)
        shards.append((shard, ShardStart(shard.shard_id, _position(cfg, shard), bound,
                                         kept.expires_at(bound) - CLOCK_MARGIN, never_read=not shard.consumed)))
    if not progress and not stored.started:
        shards.append((None, ShardStart(EVERY_SHARD, _position(cfg, None), floor, kept.expires_at(floor) - CLOCK_MARGIN,
                                        never_read=True)))
    plan.shards = [start for _, start in shards]
    positions = sorted({start.position for start in plan.shards})
    if reset:
        plan.reads_from = "where dfr admin checkpoint reset put the shards"
    elif stored.started:
        plan.reads_from = "the checkpoints"
    elif positions:
        plan.reads_from = (f"{positions[0]} (baseline.start: {base.start})" if len(positions) == 1
                           else ", ".join(positions))
    never = [start for start in plan.shards if start.never_read]
    if never and not stored.started:
        plan.start_before = min(start.expires_at for start in never)
    retention = f"Kinesis retention {info.retention_hours}h"
    for shard, start in shards:
        if start.expires_at > now:
            continue
        error = retention_mod.CheckpointOutOfRetention(None if shard is None else start.shard_id, start.bound, kept,
                                                       never_consumed=start.never_read)
        plan.failed("never_read_expired" if start.never_read else "out_of_retention", "start", error)
    if any(item.code in ("never_read_expired", "out_of_retention") for item in plan.items):
        return
    if never and (not stored.started or reset):
        soonest = min(start.expires_at for start in never)
        text = f"the replicator reads from {plan.reads_from}; start it before {_utc(soonest)} ({retention})"
        if soonest - now < START_SOON:
            plan.add("warn", "start_soon", "start", text,
                     why=f"in {_left(soonest - now)} the records it has to read can expire from Kinesis",
                     note="start replication now", commands=(dfr("start"),))
            return
        plan.ok("start", _start_ok(plan, retention), "start_ok")
        return
    plan.ok("start", _start_ok(plan, retention), "start_ok")


def _start_ok(plan: _Plan, retention: str) -> str:
    """The passed start item (F17): the reads-from and the deadline are the plan's facts, said
    once; when nothing blocks, what the item means. ``START_WOULD`` is the text the callers find it by."""
    if not any(item.mark == "fail" for item in plan.items):
        return START_WOULD
    return f"the records the replicator reads first are still in Kinesis ({retention.removeprefix('Kinesis ')})"


__all__ = ["APPLICATION_WRITES", "EVERY_SHARD", "START_SOON", "START_WOULD", "ShardStart", "StartupItem",
           "StartupPlan", "Stored", "deadline_label", "deadline_note", "first_reads_from", "first_start_deadline",
           "read_stored", "startup_plan", "tables_text"]
