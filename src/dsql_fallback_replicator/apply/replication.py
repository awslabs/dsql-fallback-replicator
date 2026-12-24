# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Start, watch and stop the shard workers and the supervisor for ``run`` (design §7, §10).

Startup order:
1. Mapping from the cached DSQL catalog and the live target catalog (17-6: no DSQL access).
2. Kinesis retention and the shard list; a checkpoint row for every shard.
3. Connection pool with replication session settings; workers; the supervisor thread.

Workers: one per shard not fully consumed, at most ``concurrency.workers``. When resharding
opens more shards, the supervisor's shard discovery adds workers up to one per shard the stream
has open, at most ``concurrency.workers`` (``ShardWorkers``).

The main thread calls ``tick()`` between lease heartbeats; it re-raises the first worker or
supervisor failure. The watchdog runs on a thread of its own (8-15).
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from ..backoff import Backoff
from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..logs import event
from ..mapping.derive import derive_mappings
from ..mapping.model import Classification, MappingSet
from ..meta import checkpoint, dlq, run_mapping, stream_identity
from ..notify import sd_notify
from ..runnable import dfr, dlq_list_command, init_command, start_commands
from ..source.aws import AwsResources
from ..source.kinesis import KinesisClient, KinesisError, KinesisThrottled, KinesisUnavailable
from ..source.retention import Retention, initial_position, stream_floor
from ..supervisor import watchdog
from ..supervisor.canary import Canary
from ..supervisor.canary import read as read_canary
from ..supervisor.catalog_refresh import (
    CatalogRefresher,
    CatalogState,
    InfeasibleTables,
    enforce_infeasible_policy,
    exclude_at_init,
    init_exclusions,
    known_tables,
    target_schemas,
)
from ..supervisor.gc import get_status
from ..supervisor.health import StreamHealth
from ..supervisor.jobs import STATUS_KEY, RunJobs
from ..supervisor.metrics import MetricsPublisher, MetricsSink, NotificationQueue, Notifier, RunStats, page
from ..supervisor.supervisor import Supervisor
from ..supervisor.verify import ContinuousVerifier, VerifySettings
from ..supervisor.verify_process import VerifierProcess, VerifyConnectors
from ..supervisor.watchdog import Stall, Watchdog
from ..target import triggers
from ..target.catalog import collect_target_catalog, load_catalog
from ..target.db import TargetDb, as_utc
from ..target.pool import TargetPool, settings_for
from .applier import (
    Applier,
    DlqThreshold,
    DlqThresholdExceeded,
    KillPoint,
    RetryPolicy,
    check_dlq_threshold,
    env_kill_point,
)
from .backpressure import Backpressure, MemoryGauge
from .batch import Batch, BatchBuilder, rebuild
from .encoding import EncodePolicy
from .holds import HoldRetrier
from .reassemble import Reassembler
from .worker import RetentionHolder, RunnerContext, ShardScheduler, ShardWorkers


class CatalogCacheEmpty(ConfigError):
    """No DSQL catalog in ``_dfr_meta``: init stores it."""


class CatalogOfOtherCluster(ConfigError):
    """The cached DSQL catalog is another cluster's."""


def catalog_state(cfg: ReplicatorConfig, db: TargetDb, *, check_triggers: bool = True,
                  check_infeasible: bool = True) -> tuple[Optional[CatalogState], list[ReplicatorError]]:
    """The cached DSQL catalog, the live target catalog and the mapping (17-5, 17-6, 17-11-3), without
    the tables init excluded (``--exclude-unsupported-tables``), and every problem that stops run, in
    the order ``load_catalogs`` raises them: so the start judgement reports them all at once.

    The state is None when there is no catalog to derive a mapping from (an empty or other cluster's
    cache). ``check_infeasible``: an infeasible table under ``mapping.on_infeasible: fail`` is a
    problem (``InfeasibleTables``), and the state keeps it infeasible. ``check_triggers``: MySQL
    triggers that would fire (D35) are a problem (``TriggerGuardError``). Every read ends with a
    rollback; nothing is written."""
    dsql = load_catalog(db, "dsql")
    db.rollback()
    if dsql is None:
        return None, [CatalogCacheEmpty(
            "the DSQL catalog cache is empty",
            why="the replicator decodes CDC records with the DSQL column types that init stores in _dfr_meta",
            action="init stores it; then start replication",
            commands=(init_command(), *start_commands()),
        )]
    cluster = dsql.server.get("cluster_id")
    if cluster is not None and cluster != cfg.source.cluster_id:
        return None, [CatalogOfOtherCluster(
            "the DSQL catalog cache belongs to a different cluster",
            why=f"cached for {cluster}, configured {cfg.source.cluster_id}",
            action="check the configuration; to switch clusters, start over (all replication state is discarded)",
            commands=stream_identity.OTHER_SETUP_COMMANDS,
        )]
    target = collect_target_catalog(db, target_schemas(cfg, dsql))
    excluded = init_exclusions(db)          # --exclude-unsupported-tables, recorded by init
    db.rollback()
    derived = exclude_at_init(derive_mappings(dsql, target, cfg.mapping, cfg.target.engine,
                                              known_source_tables=known_tables(dsql)), excluded)
    problems: list[ReplicatorError] = []
    mappings = derived
    if check_infeasible or cfg.mapping.on_infeasible == "exclude-table":
        try:
            mappings, _ = enforce_infeasible_policy(derived, cfg.mapping.on_infeasible)
        except InfeasibleTables as exc:
            problems.append(exc)
    if check_triggers:
        try:
            triggers.check_run(cfg.target.engine, mappings, target)
        except triggers.TriggerGuardError as exc:
            problems.append(exc)
    return CatalogState(dsql, target, mappings, excluded), problems


def load_catalogs(cfg: ReplicatorConfig, db: TargetDb, *, check_triggers: bool = True,
                  check_infeasible: bool = True) -> CatalogState:
    """``catalog_state``, raising its first problem. ``check_triggers``: refuse MySQL triggers that
    would fire (D35); rollback reads without it. ``check_infeasible``: refuse an infeasible table under
    ``mapping.on_infeasible: fail``; rollback reads without it and reports such tables itself (they
    stay infeasible in the mapping), since its next steps are not run's.

    An empty or other cluster's cache is a configuration error, exit 2: every start of run meets
    it again until init has run, and counted as a crash it wrote the sentinel within a minute."""
    state, problems = catalog_state(cfg, db, check_triggers=check_triggers, check_infeasible=check_infeasible)
    if problems:
        raise problems[0]
    assert state is not None
    return state


# The remedy of dead letters at or over the threshold when the replicator starts: see them, fix the
# cause, replay them, then start replication (runbook, Dead letters).
DLQ_AT_START_ACTION = "list them, fix the cause, then replay them and start replication (runbook, Dead letters)"
DLQ_AT_START_COMMANDS = (dlq_list_command(), dfr("admin", "dlq", "replay", "--all"), *start_commands())


def check_dlq_at_start(threshold: DlqThreshold, pending: int) -> None:
    """A restart must not hide the pile (8-6). Exit 2, not counted as a crash: every start finds
    the same dead letters until the operator replays or purges them, and counted it wrote the
    sentinel before the operator could act. ``pending`` leaves out a resync's dead letters
    (``dlq.pending_count(include_snapshot=False)``, D45): the resync reports its own."""
    try:
        check_dlq_threshold(threshold, pending, 0, 0)
    except DlqThresholdExceeded as exc:
        raise ConfigError(exc.what, why=f"{exc.why}; raise policy.dlq_threshold only once the cause is understood",
                          action=DLQ_AT_START_ACTION,
                          commands=DLQ_AT_START_COMMANDS) from None


def load_mappings(cfg: ReplicatorConfig, db: TargetDb) -> MappingSet:
    return load_catalogs(cfg, db).mappings


class Replication:
    def __init__(self, cfg: ReplicatorConfig, *, kinesis: KinesisClient, open_target: Callable[[], TargetDb],
                 owner_id: str, log: logging.Logger, kill_point: KillPoint = env_kill_point,
                 idle_sleep: float = 1.0, monotonic: Callable[[], float] = time.monotonic,
                 job_intervals: Optional[Mapping[str, float]] = None, aws: Optional[AwsResources] = None,
                 open_dsql: Optional[Callable[[], TargetDb]] = None, metrics_sink: Optional[MetricsSink] = None,
                 notifier: Optional[Notifier] = None, on_stall: Optional[Callable[[Stall], None]] = None,
                 verify_connectors: Optional[VerifyConnectors] = None) -> None:
        self.cfg = cfg
        self.kinesis = kinesis
        self._open_target = open_target
        self.owner_id = owner_id
        self.log = log
        self._kill_point = kill_point
        self._idle_sleep = idle_sleep
        self._monotonic = monotonic
        self._job_intervals = dict(job_intervals or {})
        self.aws = aws
        self._open_dsql = open_dsql
        self._on_stall = on_stall
        self._verify_connectors = verify_connectors
        self.stop_event = threading.Event()
        self.shard_workers: Optional[ShardWorkers] = None
        self.pool: Optional[TargetPool] = None
        self.scheduler: Optional[ShardScheduler] = None
        self.catalogs: Optional[CatalogState] = None
        self.retention: Optional[RetentionHolder] = None
        self.applier: Optional[Applier] = None
        self.holds: Optional[HoldRetrier] = None
        self.reassembler: Optional[Reassembler] = None
        self.refresher: Optional[CatalogRefresher] = None
        self.canary: Optional[Canary] = None
        self.supervisor: Optional[Supervisor] = None
        self.verifier: Optional[ContinuousVerifier | VerifierProcess] = None
        self.jobs: Optional[RunJobs] = None
        self.stats = RunStats()
        self.health = StreamHealth()
        self.watch = Watchdog(cfg.concurrency.watchdog_seconds)
        self.publisher = MetricsPublisher(metrics_sink, cfg.observability.cloudwatch_namespace,
                                          {"CdcStream": cfg.source.cdc_stream_id or ""}, log)
        self.notifications = NotificationQueue(notifier, log)
        self.floor = datetime.min.replace(tzinfo=timezone.utc)
        self.started_at = datetime.now(timezone.utc)
        self.first_run_at: Optional[datetime] = None
        self._policy = EncodePolicy.of(cfg.policy)
        self._failure: Optional[BaseException] = None
        self._failure_lock = threading.Lock()

    @property
    def mappings(self) -> Optional[MappingSet]:
        return self.catalogs.mappings if self.catalogs is not None else None

    # ------------------------------------------------------------------ start

    def start(self, db: TargetDb, *, catalogs: Optional[CatalogState] = None) -> None:
        """Start replicating, holding the lease. ``catalogs``: the start judgement's (``startup_plan``),
        so that run starts with what it judged and does not read the catalogs twice; None reads them.
        Publishes the mapping's fingerprints for a resync (D42)."""
        cfg = self.cfg
        self.catalogs = catalogs if catalogs is not None else load_catalogs(cfg, db)
        counts = self.catalogs.mappings.counts()
        identity = stream_identity.read_identity(db)
        db.rollback()
        assert identity is not None  # checked by run's startup checks
        self.floor = stream_floor(identity.kinesis_created_at, cfg.baseline.cutover_at)
        threshold = DlqThreshold(cfg.policy.dlq_threshold.count, cfg.policy.dlq_threshold.ratio_1h)
        check_dlq_at_start(threshold, dlq.pending_count(db, include_snapshot=False))
        installed = db.fetchone(f"SELECT installed_at FROM {db.dialect.meta('meta_version')} WHERE id = 1")
        self.first_run_at = as_utc(installed[0]) if installed else None
        previous = get_status(db, STATUS_KEY)
        db.rollback()
        info = self._kinesis_at_start("DescribeStreamSummary", self.kinesis.describe_stream)
        now = datetime.now(timezone.utc)
        # The last run's view of the retention period: an increase made while run was stopped
        # protects only records that had not expired yet (design §3.12).
        seen = (previous or {}).get("retention") or {}
        before = Retention.from_cache(timedelta(hours=int(seen["hours"])) if seen.get("hours") else
                                      timedelta(hours=info.retention_hours), seen.get("increases"))
        self.retention = RetentionHolder(before.period, before.increases)
        self.retention.observe(timedelta(hours=info.retention_hours), now)
        self.health.retention_hours, self.health.retention_checked_at = info.retention_hours, now
        self.health.retention_increases = self.retention().as_cache()
        shards = self._kinesis_at_start("ListShards", self.kinesis.list_shards)
        checkpoint.ensure_shards(db, shards)
        # The mapping run applies changes with, for a resync (D42): run holds the lease now.
        run_mapping.publish(db, self.catalogs.mappings, owner=self.owner_id)
        db.commit()
        progress = checkpoint.load_progress(db)
        db.rollback()

        open_shards = sum(1 for p in progress.values() if not p.closed)
        workers = max(1, min(open_shards, cfg.concurrency.workers))
        self.scheduler = ShardScheduler(progress, workers)
        settings = settings_for(cfg.target.engine, cfg.policy.zero_date)
        self.pool = TargetPool(self._open_target, settings, size=pool_size(workers))
        self._build_components(threshold)
        self._start_threads(workers)
        event(self.log, logging.INFO, "replication started", workers=workers, max_workers=cfg.concurrency.workers,
              shards=len(progress), open_shards=open_shards, retention_hours=info.retention_hours,
              tables_ok=counts[Classification.OK], tables_with_warnings=counts[Classification.OK_WITH_WARNINGS],
              tables_excluded=counts[Classification.EXCLUDED], unmapped_new=counts[Classification.UNMAPPED_NEW],
              canary=cfg.evidence.canary, cloudwatch=self.publisher.enabled)
        # One line per table, not per column: twenty of them buried the start's other lines.
        for mapping in self.catalogs.mappings.tables.values():
            if mapping.warnings:
                event(self.log, logging.WARNING, "mapping warnings", table=mapping.source_key,
                      count=len(mapping.warnings), warnings=list(mapping.warnings))
        assert self.jobs is not None
        self.jobs.restore_counters(previous)

    def _kinesis_at_start(self, what: str, call: Callable[[], Any]) -> Any:
        """Throttling and short Kinesis outages at start are retried with backoff (3-8). Past half the
        lease TTL (the lease is not renewed yet) the error ends run, which systemd restarts without
        counting it as a crash (D48)."""
        deadline = self._monotonic() + self.cfg.lease.ttl_seconds / 2
        backoff = Backoff(0.5, 5.0)
        while True:
            try:
                return call()
            except (KinesisThrottled, KinesisUnavailable) as exc:
                if self._monotonic() >= deadline:
                    raise
                event(self.log, logging.WARNING, "Kinesis call failed at start; retrying", call=what, error=str(exc))
                time.sleep(backoff.next_delay())

    def _build_components(self, threshold: DlqThreshold) -> None:
        cfg, pool, policy = self.cfg, self.pool, self._policy
        assert pool is not None and self.catalogs is not None
        mappings = lambda: self.mappings  # noqa: E731 - always the current reference (6-6)
        self.applier = Applier(
            pool, self.owner_id, mappings, kill_point=self._kill_point,  # type: ignore[arg-type]
            retry=RetryPolicy(cfg.retry.base_seconds, cfg.retry.cap_seconds, cfg.retry.max_retries),
            dlq_threshold=threshold, hold_timeout_seconds=cfg.policy.hold_timeout_seconds, stop=self.stop_event, stats=self.stats,
            on_catalog_error=self._catalog_error)
        self.holds = HoldRetrier(pool, self.applier, mappings, policy)  # type: ignore[arg-type]
        self.reassembler = Reassembler(pool, self.applier, mappings, policy,  # type: ignore[arg-type]
                                       on_unknown_column=cfg.mapping.on_unknown_column,
                                       refresh_catalog=self.refresh_catalog, log=self.log)
        self.refresher = CatalogRefresher(cfg, state=self.catalogs, publish=self._publish_catalogs,
                                          open_dsql=self._dsql, pool=pool, owner_id=self.owner_id, log=self.log)

        def read_applied() -> Any:
            with pool.connection() as db:
                try:
                    return read_canary(db)
                finally:
                    db.rollback()

        self.canary = Canary(schema=cfg.source.canary_schema, open_dsql=self._dsql, read_applied=read_applied,
                             enabled=cfg.evidence.canary, stall_seconds=cfg.evidence.canary_stall_seconds,
                             log=self.log, in_backlog=self._canary_in_backlog)
        self.jobs = RunJobs(self)

    def _start_threads(self, workers: int) -> None:
        cfg, pool = self.cfg, self.pool
        assert pool is not None and self.scheduler is not None and self.retention is not None
        assert self.applier is not None and self.jobs is not None

        def builder(shard_id: str) -> BatchBuilder:
            return BatchBuilder(shard_id, lambda: self.mappings, self._policy,  # type: ignore[arg-type,return-value]
                                max_rows=cfg.concurrency.batch_rows, max_bytes=cfg.concurrency.batch_bytes,
                                max_wait_seconds=cfg.concurrency.batch_wait_seconds,
                                on_unknown_column=cfg.mapping.on_unknown_column)

        ctx = RunnerContext(
            kinesis=self.kinesis,
            applier=self.applier,
            builder_factory=builder,
            floor=self.floor,
            # START_MARGIN before cutover_at (retention.first_read_at), as the floor above.
            initial=initial_position(cfg.baseline.start, cfg.baseline.cutover_at),
            retention=self.retention,
            backpressure=Backpressure(MemoryGauge(cfg.concurrency.memory_limit_bytes),
                                      pool_wait_seconds=lambda: pool.last_wait_seconds),
            refresh_catalog=self.refresh_catalog,
            on_unknown_column=cfg.mapping.on_unknown_column,
            reassembler=self.reassembler,
            stats=self.stats,
            watch=self.watch,
            log=self.log,
        )
        self.shard_workers = self._new_shard_workers(ctx)
        self.shard_workers.start(workers)
        activity = self.watch.add(watchdog.Activity("dfr-supervisor"))
        self.supervisor = Supervisor(self.jobs.jobs(self._job_intervals), stop=self.stop_event, on_fatal=self._fail,
                                     log=self.log, activity=activity)
        self.supervisor.start()
        self.watch.start(stop=self.stop_event, on_stall=self._stalled, ping=lambda: sd_notify("WATCHDOG=1"))
        if cfg.verify.enabled and self._open_dsql is not None:
            settings = VerifySettings(cfg.verify.interval_seconds, cfg.verify.chunk_rows, cfg.verify.source_rps)
            if cfg.verify.isolation == "process":
                if self._verify_connectors is None:
                    raise ReplicatorError("verify.isolation: process needs connectors for the verification process")
                self.verifier = VerifierProcess(
                    settings=settings, connectors=self._verify_connectors, catalogs=lambda: self.catalogs,
                    engine=cfg.target.engine, policy=self._policy, lagging=self.lagging, stop=self.stop_event,
                    log=self.log, canary_enabled=cfg.evidence.canary)
            else:
                self.verifier = ContinuousVerifier(
                    settings=settings, open_dsql=self._dsql, open_target=self._open_target,
                    catalogs=lambda: self.catalogs, engine=cfg.target.engine, policy=self._policy,
                    lagging=self.lagging, stop=self.stop_event, log=self.log, canary_enabled=cfg.evidence.canary)
            self.verifier.start()

    def _new_shard_workers(self, ctx: RunnerContext) -> ShardWorkers:
        """Added workers get their connections first: the pool grows before they start."""
        pool = self.pool_or_fail()
        assert self.scheduler is not None
        return ShardWorkers(self.scheduler, ctx, self.stop_event, self._fail, max_workers=self.cfg.concurrency.workers,
                            idle_sleep=self._idle_sleep, before_growth=lambda count: pool.grow(pool_size(count)))

    # ------------------------------------------------------------------ shared services for jobs and workers

    def _dsql(self) -> TargetDb:
        if self._open_dsql is None:
            raise ReplicatorError("no DSQL connection is configured for this run")
        return self._open_dsql()

    def _publish_catalogs(self, state: CatalogState) -> None:
        self.catalogs = state

    def refresh_catalog(self, tables: frozenset[str], *, reason: str = "records do not match the catalog",
                        force: bool = False) -> None:
        """Re-read both catalogs (17-9). Rate limited unless ``force``; never raises for DSQL being down."""
        if self.refresher is None:
            return
        self.refresher.refresh(reason=reason, force=force, tables=tables)

    def _catalog_error(self, batch: Batch) -> Optional[Batch]:
        """The target rejected a column or table (17-11-2): re-read the target catalog, rebuild."""
        if self.refresher is None:
            return None
        try:
            self.refresher.refresh(reason="the target rejected a column or table", dsql=False, force=True)
        except triggers.TriggerGuardError:
            raise
        except _REFRESH_ERRORS as exc:
            event(self.log, logging.WARNING, "target catalog refresh failed", error=str(exc)[:500])
            return None
        assert self.mappings is not None
        return rebuild(batch, self.mappings, self._policy, self.cfg.mapping.on_unknown_column)

    def notify(self, subject: str, message: str) -> None:
        self.notifications.send(*page(self.cfg, self.owner_id, subject, message))

    def pool_or_fail(self) -> TargetPool:
        assert self.pool is not None
        return self.pool

    def holds_or_fail(self) -> HoldRetrier:
        assert self.holds is not None
        return self.holds

    def reassembler_or_fail(self) -> Reassembler:
        assert self.reassembler is not None
        return self.reassembler

    @property
    def worker_count(self) -> int:
        """Shard worker threads started (they only stop with run)."""
        return len(self.shard_workers) if self.shard_workers is not None else 0

    def job_summary(self) -> Mapping[str, Mapping[str, object]]:
        return self.supervisor.summary() if self.supervisor is not None else {}

    def lagging(self) -> bool:
        """Behind the stream tip, or no shard read yet: background work waits (9-9, 12-9)."""
        behind = self.stats.max_millis_behind
        return behind is None or behind >= self.cfg.concurrency.background_pause_lag_seconds * 1000

    def _canary_in_backlog(self) -> bool:
        """The rule of ``health.canary_waits_in_backlog``, from the live counters (D71). They still
        count a closed shard until its worker drops it, where the status document does not
        (``current_shard_lags``, D86): only the canary log's wording ("delayed" or "stalled")
        depends on this, for that moment."""
        behind = self.stats.max_millis_behind
        return (behind is not None and behind > self.cfg.rollback.lag_threshold_seconds * 1000
                and self.stats.applied_recently())

    def stream_position(self) -> Optional[datetime]:
        with self.pool_or_fail().connection() as db:
            progress = checkpoint.load_progress(db)
            db.rollback()
        return checkpoint.stream_position(progress.values())

    def discover(self) -> None:
        """New shards after resharding (3-5), and workers for them up to ``concurrency.workers``.
        Failures only warn."""
        assert self.shard_workers is not None
        try:
            shards = self.kinesis.list_shards()
            with self.pool_or_fail().connection() as db:
                added = checkpoint.ensure_shards(db, shards)
            if added:
                event(self.log, logging.INFO, "new shards", count=added)
            self.shard_workers.add_shards(shards)
        except (KinesisError, ReplicatorError) as exc:
            event(self.log, logging.WARNING, "shard discovery failed", error=str(exc))

    # ------------------------------------------------------------------ main thread

    def _fail(self, exc: BaseException) -> None:
        with self._failure_lock:
            if self._failure is None:
                self._failure = exc
        self.stop_event.set()

    def tick(self) -> None:
        """Called by the main thread between heartbeats. Raises the first failure."""
        with self._failure_lock:
            failure = self._failure
        if failure is not None:
            raise failure

    def _stalled(self, stall: Stall) -> None:
        # Not "so systemd restarts the replicator": the exit that follows can be the one that writes
        # the sentinel. Its next event says which.
        event(self.log, logging.CRITICAL, "progress stalled: the replicator exits now",
              thread=stall.thread, operation=stall.operation, seconds=int(stall.seconds),
              limit_seconds=self.cfg.concurrency.watchdog_seconds)
        if self._on_stall is not None:
            self._on_stall(stall)
        else:
            self._fail(ReplicatorError("progress stalled", why=f"{stall.thread}: {stall.operation}"))

    def stop(self, timeout: float = 30.0) -> None:
        self.stop_event.set()
        if self.shard_workers is not None:
            self.shard_workers.join(timeout)
        if self.supervisor is not None:
            self.supervisor.join(timeout)
        if self.verifier is not None:
            self.verifier.join(timeout)
        self.watch.join(timeout)
        if self.canary is not None:
            self.canary.close()
        self.notifications.flush()
        if self.pool is not None:
            self.pool.close()

    @property
    def failure(self) -> Optional[BaseException]:
        with self._failure_lock:
            return self._failure


def pool_size(workers: int) -> int:
    """Target connections: the workers, the supervisor and one spare for hold retries or a
    catalog read (9-3)."""
    return workers + 2


def _db_errors() -> tuple[type[BaseException], ...]:
    import mysql.connector
    import psycopg

    return psycopg.Error, mysql.connector.Error, OSError


_DB_ERRORS = _db_errors()
# A failed catalog refresh. Named and annotated: mypy cannot check an except tuple that
# unpacks the variable-length _DB_ERRORS.
_REFRESH_ERRORS: tuple[type[BaseException], ...] = (ReplicatorError, *_DB_ERRORS)
