# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The periodic jobs of ``run`` (design §7). Each job is a short unit of work on the supervisor
thread; writes are lease-checked transactions of their own.

| job          | every  | what                                                                  |
|--------------|--------|-----------------------------------------------------------------------|
| holds        | 5 s    | retry held records (20-7)                                             |
| canary       | 10 s   | write the DSQL canary, read the target's (19-6, 19-7)                 |
| stream       | 60 s   | CDC stream status, Kinesis retention; drain and stop on FAILED (8-8)  |
| shards       | 60 s   | new shards after resharding (3-5)                                     |
| status       | 60 s   | status_cache and its local copy, verdict transitions, CloudWatch, SNS, |
|              |        | heartbeat log; answers a mapping refresh request                      |
| reassembly   | 60 s   | complete chunked records left by a crash (4-6)                        |
| ledger       | 60 s   | open transactions -> incomplete (19-3)                                |
| catalog      | 10 min | re-read both catalogs, re-derive the mapping (17-7)                   |
| fragments    | 10 min | fragment timeouts, orphan cleanup (4-5)                               |
| cleanup      | 10 min | tx_ledger GC (19-4)                                                   |
| watermarks   | 10 min | watermark and tombstone GC (5-6, 5-9)                                 |
| aurora       | 10 min | inactive replication slots, binlog (design §18.1)                     |

Cleanup and watermark GC are skipped while a shard is more than
``concurrency.background_pause_lag_seconds`` behind the stream tip (9-9).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

from .. import __version__, systemd
from ..config.digest import all_digests
from ..config.layers import last_loaded
from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..logs import event
from ..meta import (
    checkpoint,
    cutback_log,
    dlq,
    fragments,
    hold,
    init_record,
    ledger,
    lease,
    markers,
    resync_run,
    run_mapping,
    snapshot_progress,
    trust,
    verify_log,
)
from ..cli.output import command_lines, unglued, when
from ..runnable import rebuild_after_stream_replaced, run_command
from ..sentinel import STATE_DIR_ENV, SYSTEMD_STATE_ENV, instance_name
from ..source import retention as retention_mod
from ..target.db import TargetDb
from . import gc
from . import verify as verify_mod
from .catalog_refresh import columns_not_replicated, counts as table_counts
from .health import (
    action_for,
    commands_for,
    inactive_slots_note,
    TERMINAL_STREAM_STATES,
    Assessment,
    Thresholds,
    Verdict,
    canary_stalled,
    canary_waits_in_backlog,
    current_shard_lags,
    evaluate,
)
from .metrics import metric_values
from .supervisor import Job

# After a FAILED CDC stream (runbook f): a new stream from the admin shell (the stream script,
# as status prints it for stream_failed: it passes over the failed one), its id in the file only
# where the file names one (D109), then the host.
# A lowercase fragment with no final period (STYLE rule 2, the 2026-12-07 output review, X4): it
# is run's action, and the SNS notice puts it after "Then:".
STREAM_FAILED_STEPS = (f"create a new CDC stream: in the admin shell, {run_command('stream').text} (it passes "
                       "over the failed stream, shows what it does, then asks); if the configuration sets "
                       "source.cdc_stream_id, put the new one there; then on this host: "
                       f"{rebuild_after_stream_replaced()} (runbook, CDC stream FAILED)")

if TYPE_CHECKING:
    from ..apply.replication import Replication

# Reasons meaning a rollback now would lose data: rows that differ from DSQL, DSQL columns or
# tables the target does not get. The verdict is often DEGRADED for weeks already (table warnings,
# an overdue dry run), so one of these appearing would change nothing a notification waits for.
DATA_AT_RISK = ("verify_mismatch", "columns_not_replicated", "unmapped_new")

INTERVALS: dict[str, float] = {
    "holds": 5.0,
    "canary": 10.0,
    "stream": 60.0,
    "shards": 60.0,
    "status": 60.0,
    "reassembly": 60.0,
    "ledger": 60.0,
    "catalog": 600.0,
    "fragments": 600.0,
    "cleanup": 600.0,
    "watermarks": 600.0,
    "aurora": 600.0,
}
# Seconds after start of the first run; the rest wait one interval.
FIRST_DELAY: dict[str, float] = {"stream": 0.0, "canary": 0.0, "reassembly": 0.0, "fragments": 0.0, "aurora": 0.0,
                                 "status": 5.0}
STATUS_KEY = "run"
# A DEGRADED notice goes out on the second DEGRADED (or worse) evaluation in a row, one status
# interval apart less its jitter (60 s: 54 s); BROKEN at once (D18). A flapping hold or lag sent
# two notices a minute.
NOTICE_AFTER_INTERVALS = 0.9
DEGRADED_NOTICE_AFTER = timedelta(seconds=INTERVALS["status"] * NOTICE_AFTER_INTERVALS)
STATUS_COPY_SUFFIX = ".status.json"
# Tables listed by name in the status document: every table that is not plainly ok, at most this many.
MAX_LISTED_TABLES = 200
# Consumed fragment markers and complete ledger rows outlive the Kinesis retention by this much.
RETENTION_MARGIN = timedelta(days=1)
_GC_ROUNDS = 20
_GC_LIMIT = 10_000


def _now() -> datetime:
    return datetime.now(timezone.utc)


class RunJobs:
    def __init__(self, run: "Replication") -> None:
        self.run = run
        self.cfg = run.cfg
        self.log = run.log
        self._last_cdc_status: Optional[str] = None
        self._cdc_check_failing = False
        self._last_retention: Optional[int] = None
        self._paused = False
        self.assessment: Optional[Assessment] = None
        self.aurora = gc.AuroraCheck()
        self._untracked_before = 0
        self._first_round_before: Optional[datetime] = None    # from the last run's status document
        self.last_status: Optional[dict[str, Any]] = None
        # What the subscribers of run's notices were last told (D18): the first evaluation is the
        # baseline, told nothing; a recovery is sent only after a notice was.
        self._heard: Optional[Verdict] = None
        self._told = False
        self._worse_since: Optional[datetime] = None          # a DEGRADED evaluation not notified yet
        self._notice_after = DEGRADED_NOTICE_AFTER            # one status interval (shorter in tests)
        self._config_block: Optional[dict[str, Any]] = None
        self._copy_failing = False
        self._reloads_failing = False

    def jobs(self, intervals: Optional[dict[str, float]] = None) -> list[Job]:
        chosen = {**INTERVALS, "canary": float(self.cfg.evidence.canary_interval_seconds), **(intervals or {})}
        self._notice_after = timedelta(seconds=chosen["status"] * NOTICE_AFTER_INTERVALS)
        return [Job(name, chosen[name], getattr(self, f"job_{name}"), FIRST_DELAY.get(name, -1.0))
                for name in INTERVALS]

    # ------------------------------------------------------------------ helpers

    def _write(self, fn: Callable[[TargetDb], Any]) -> Any:
        """One short lease-checked transaction."""
        with self.run.pool_or_fail().connection() as db:
            lease.check_for_batch(db, self.run.owner_id)
            result = fn(db)
            db.commit()
            return result

    def _read(self, fn: Callable[[TargetDb], Any]) -> Any:
        with self.run.pool_or_fail().connection() as db:
            try:
                return fn(db)
            finally:
                db.rollback()

    def _lagging(self) -> bool:
        behind = self.run.stats.max_millis_behind
        lagging = behind is not None and behind >= self.cfg.concurrency.background_pause_lag_seconds * 1000
        if lagging != self._paused:
            self._paused = lagging
            event(self.log, logging.WARNING if lagging else logging.INFO,
                  "background cleanup paused: replication is behind" if lagging else "background cleanup resumed",
                  millis_behind=behind)
        return lagging

    def _gc(self, delete: Callable[[TargetDb], int]) -> int:
        total = 0
        for _ in range(_GC_ROUNDS):
            if self.run.stop_event.is_set() or self._lagging():
                break
            deleted = self._write(delete)
            total += deleted
            if deleted < _GC_LIMIT:
                break
        return total

    # ------------------------------------------------------------------ jobs

    def job_holds(self) -> None:
        result = self.run.holds_or_fail().run_due()
        if result is not None and (result.winners or result.held or result.dlq):
            event(self.log, logging.INFO, "holds retried", applied=result.winners, still_held=result.held,
                  dead_lettered=result.dlq)

    def job_canary(self) -> None:
        canary = self.run.canary
        if canary is None:
            return
        canary.write()
        canary.check()

    def job_shards(self) -> None:
        self.run.discover()

    def job_stream(self) -> None:
        run, health = self.run, self.run.health
        now = _now()
        try:
            info = run.kinesis.describe_stream()
        except Exception as exc:  # noqa: BLE001 - a missed check keeps the last known retention
            event(self.log, logging.WARNING, "Kinesis stream check failed", error=str(exc)[:500])
        else:
            assert run.retention is not None
            run.retention.observe(timedelta(hours=info.retention_hours), now)
            health.retention_hours, health.retention_checked_at = info.retention_hours, now
            health.retention_increases = run.retention().as_cache()
            if self._last_retention is not None and info.retention_hours != self._last_retention:
                event(self.log, logging.WARNING, "Kinesis retention changed", hours=info.retention_hours,
                      before=self._last_retention)
            self._last_retention = info.retention_hours
        assert run.aws is not None, "run passes its AwsResources"
        # run starts with the id in the file or the one init recorded (_startup_checks).
        assert self.cfg.source.cdc_stream_id is not None, "run resolves the CDC stream before its jobs"
        try:
            cdc = run.aws.cdc_stream(self.cfg.source.cluster_id, self.cfg.source.cdc_stream_id)
        except ReplicatorError as exc:
            # DSQL itself may be down; replication of what Kinesis holds goes on (8-8).
            health.cdc_check_error = exc.what
            if not self._cdc_check_failing:
                event(self.log, logging.WARNING, "CDC stream status unavailable; replication continues",
                      error=exc.what, why=exc.why)
            self._cdc_check_failing = True
        else:
            if self._cdc_check_failing:
                event(self.log, logging.INFO, "CDC stream status available again", status=cdc.status)
            self._cdc_check_failing = False
            health.cdc_status, health.cdc_error, health.cdc_checked_at = cdc.status, cdc.error, now
            health.cdc_check_error = None
            if cdc.status != self._last_cdc_status:
                self._stream_transition(cdc.status, cdc.error)
            self._last_cdc_status = cdc.status
            if cdc.status in TERMINAL_STREAM_STATES and health.failed_at is None:
                health.failed_at = now
        if health.failed_at is not None:
            self._drain_check(health.failed_at)

    def _stream_transition(self, status: str, error: Optional[str]) -> None:
        before = self._last_cdc_status
        if status == "IMPAIRED":
            event(self.log, logging.WARNING, "CDC stream is IMPAIRED: DSQL retries the failing record",
                  error=error, before=before)
        elif status in TERMINAL_STREAM_STATES:
            event(self.log, logging.ERROR, "CDC stream can no longer deliver changes; applying what Kinesis holds, "
                  "then stopping", status=status, error=error, before=before)
            self.run.notify(f"CDC stream {status}",
                            f"The DSQL CDC stream {self.cfg.source.cdc_stream_id} is {status} "
                            f"({error or 'no reason'}). "
                            f"The replicator applies the records already in Kinesis and then stops. Then: "
                            f"{STREAM_FAILED_STEPS}")
        elif before is not None:
            event(self.log, logging.INFO, "CDC stream status changed", status=status, before=before)

    def _drain_check(self, failed_at: datetime) -> None:
        """Every record delivered before the stream failed is applied: stop (8-8)."""
        progress = self._read(checkpoint.load_progress)
        open_shards = [p for p in progress.values() if not p.closed]
        if any(p.caught_up_at is None or p.caught_up_at < failed_at for p in open_shards):
            return
        # Exit 2, not restarted by systemd and not counted as a crash: a new stream must be made first.
        raise ConfigError(
            "the CDC stream failed; every record it delivered has been applied",
            why=f"{self.cfg.source.cdc_stream_id} stopped delivering at about "
                f"{when(failed_at, datetime.now(timezone.utc), ago=False)}; changes "
                "committed in DSQL after that are not captured",
            action=f"{STREAM_FAILED_STEPS}; the replicator stops so that the target is not mistaken for current",
        )

    def job_status(self) -> None:
        doc = self.status_document()
        text = json.dumps(doc, default=str)
        self._write(lambda db: gc.put_status(db, STATUS_KEY, text))
        self.last_status = doc
        self._write_copy(text)
        # After the document: a refresh that fails is the job's failure, as the catalog job's is,
        # and leaves the document written.
        self._answer_refresh_request()

    def _answer_refresh_request(self) -> None:
        """``admin mapping refresh`` and a resync ask run to take the current mapping (D42): a
        forced catalog refresh, which publishes the fingerprints, then the acknowledgement."""
        requested = self._read(run_mapping.pending_request)
        if requested is None:
            return
        self.run.refresh_catalog(frozenset(), reason="asked by admin mapping refresh", force=True)
        self._write(lambda db: run_mapping.acknowledge(db, requested))
        event(self.log, logging.INFO, "mapping refresh request answered", requested_at=requested.isoformat())

    def _write_copy(self, text: str) -> None:
        """The status document, also in ``<state_dir>/<instance>.status.json``: ``status`` shows it
        when it cannot read the target (F57). Atomic, 0640. Written only where systemd (or
        ``DFR_STATE_DIR``) names the state directory; never raises."""
        path = status_copy_path(_configured(self.cfg))
        if path is None:
            return
        temporary = path.with_name(f".{path.name}.{os.getpid()}")
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o640)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(text)
            os.chmod(temporary, 0o640)
            os.replace(temporary, path)
        except OSError as exc:
            try:
                temporary.unlink()
            except OSError:
                pass
            if not self._copy_failing:
                event(self.log, logging.WARNING, "the local copy of the status document is not written",
                      path=str(path), error=str(exc)[:300])
            self._copy_failing = True
        else:
            self._copy_failing = False

    def job_reassembly(self) -> None:
        report = self.run.reassembler_or_fail().scan()
        if report.applied or report.crc_failed or report.duplicates or report.invalid:
            event(self.log, logging.INFO, "reassembly scan", applied=report.applied, crc_failed=report.crc_failed,
                  duplicates=report.duplicates, invalid=report.invalid, waiting=report.waiting)

    def job_fragments(self) -> None:
        assert self.run.retention is not None
        policy = self.cfg.policy
        self.run.reassembler_or_fail().expire(
            self.run.stream_position(), warn_after=timedelta(seconds=policy.fragment_warn_seconds),
            give_up_after=timedelta(seconds=policy.fragment_timeout_seconds),
            markers_before=_now() - self.run.retention.period - RETENTION_MARGIN)

    def job_ledger(self) -> None:
        position = self.run.stream_position()
        if position is None:
            return
        cutoff = position - timedelta(seconds=self.cfg.evidence.ledger_open_timeout_seconds)
        rows = self._write(lambda db: ledger.timeout_open(db, cutoff))
        if rows:
            tables = sorted({t for r in rows for t in r.table_keys})
            event(self.log, logging.WARNING, "transactions incomplete", count=len(rows), tables=tables[:20],
                  tx_ids=[r.tx_id for r in rows[:10]], missing=sum(r.missing for r in rows))

    def job_catalog(self) -> None:
        self.run.refresh_catalog(frozenset(), reason="periodic", force=True)

    def job_cleanup(self) -> None:
        if self._lagging():
            return
        assert self.run.retention is not None
        evidence = self.cfg.evidence
        keep = (timedelta(hours=evidence.ledger_retention_hours) if evidence.ledger_retention_hours
                else self.run.retention.period)
        cutoff = _now() - keep - RETENTION_MARGIN
        ledger_rows = self._gc(lambda db: ledger.gc(db, cutoff, _GC_LIMIT))
        if ledger_rows:
            event(self.log, logging.INFO, "cleanup", tx_ledger=ledger_rows)

    def job_watermarks(self) -> None:
        assert self.run.retention is not None
        cutoff = gc.cutoff_ns(_now(), self.run.retention.period)
        deleted = steps = 0
        for _ in range(_GC_ROUNDS):
            if self.run.stop_event.is_set() or self._lagging():
                break

            def step(db: TargetDb) -> gc.Step:
                result = gc.watermark_step(db, cutoff, gc.load_position(db))
                gc.save_position(db, result.position)
                return result

            result = self._write(step)
            deleted += result.deleted
            steps += 1
            if result.position is None:
                break           # reached the end; the next run starts over
        if deleted:
            event(self.log, logging.INFO, "watermarks cleaned", deleted=deleted, ranges=steps)

    def job_aurora(self) -> None:
        try:
            self.aurora = self._read(gc.aurora_check)
        except Exception as exc:  # noqa: BLE001 - a missing privilege must not stop replication
            self.aurora = gc.AuroraCheck(error=str(exc)[:300])
            return
        if self.aurora.inactive_slots:
            # On a database others use (target.existing) the slots are its owner's: no drop (NC-40, F-2).
            existing = getattr(self.cfg.target, "existing", None)
            event(self.log, logging.WARNING, "inactive replication slots retain WAL on the target",
                  slots=self.aurora.inactive_slots, retained_wal_bytes=self.aurora.retained_wal_bytes,
                  action=(inactive_slots_note(len(self.aurora.inactive_slots), existing) if existing else
                          "drop them with SELECT pg_drop_replication_slot('<name>') once the forward CDC is gone"))

    # ------------------------------------------------------------------ status document (design §9.1)

    def status_document(self) -> dict[str, Any]:
        run = self.run
        replicated = [k for k, m in run.mappings.tables.items() if m.replicable] if run.mappings else []

        def counts(db: TargetDb) -> dict[str, Any]:
            holds, oldest = hold.count(db)
            ledgers = ledger.counts(db)
            mains = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('fragment_buffer')} "
                                f"WHERE idx = {fragments.MAIN_INDEX}")     # one row per chunked image
            found = {"hold": holds, "hold_oldest_seconds": oldest, "dlq_pending": dlq.pending_count(db),
                     "incomplete_tx": ledgers["incomplete"], "open_tx": ledgers["open"],
                     "chunked_waiting": int(mains[0]) if mains else 0,
                     "progress": checkpoint.load_progress(db), "last_dry_run_at": cutback_log.last_dry_run_at(db),
                     "verify": verify_mod.summary(db, replicated, run.verifier, enabled=self.cfg.verify.enabled)}
            # Last, and on their own: a failure here leaves the document as it was before (D44).
            try:
                found["reloads"] = reloads(db, replicated)
            except Exception as exc:  # noqa: BLE001 - the status document must still be written
                found["reloads"] = {"error": str(exc)[:300]}
            return found

        found = self._read(counts)
        reload_doc = found.pop("reloads", None) or {}
        if "error" in reload_doc and not self._reloads_failing:
            event(self.log, logging.WARNING, "the reload and trust records could not be read",
                  error=reload_doc["error"])
        self._reloads_failing = "error" in reload_doc
        # Counters after the read, which takes seconds on a busy target: the lag in the document
        # and in CloudWatch is that of the moment it is written, and ``updated_at`` is no earlier
        # than any per-shard figure (``status`` compares it with the checkpoint rows it reads).
        snapshot = run.stats.snapshot()
        now = _now()
        progress = found.pop("progress")
        last_dry_run = found.pop("last_dry_run_at")
        verify_doc = found.pop("verify")
        verify_doc["first_round_started_at"] = _earliest(verify_doc.get("first_round_started_at"),
                                                         self._first_round_before)
        # Merged last: its unverified counts a match only after the last reload and reset.
        verify_doc.update(reload_doc.get("trust") or {})
        # The same rule as ``status``: a shard whose closing batch is committed does not count even
        # if its worker has not dropped it from the statistics yet.
        shard_lag = current_shard_lags(snapshot.shard_millis_behind, now, progress)
        behind = max(shard_lag.values(), default=None)
        assert run.retention is not None and run.mappings is not None
        retention = run.retention()
        shards = retention_mod.stream_headroom(progress.values(), run.floor, retention, now)
        headroom = shards[0].remaining if shards else None
        canary = run.canary.state.as_cache() if run.canary is not None else {"canary_enabled": False}
        tables = dict(table_counts(run.mappings))
        unmapped = sorted(k for k, m in run.mappings.tables.items() if m.classification.value == "unmapped-new")
        dropped_columns = columns_not_replicated(run.mappings)
        listed = [{"table": k, "classification": m.classification.value, "target": m.target_key or None,
                   "reasons": list(m.reasons), "warnings": list(m.warnings)}
                  for k, m in sorted(run.mappings.tables.items()) if m.classification.value != "ok"]
        last_applied = snapshot.last_applied_ts_ns
        doc: dict[str, Any] = {
            "version": 1,
            "updated_at": now.isoformat(),
            "process": {"alive": True, "pid": os.getpid(), "started_at": run.started_at.isoformat(),
                        "lease_owner": run.owner_id, "replicator_version": __version__,
                        "workers": run.worker_count},
            "frozen_at": None,
            "lag": {**canary, "max_millis_behind": behind,
                    "end_to_end_seconds": snapshot.end_to_end_seconds(now),
                    "last_applied_at": (datetime.fromtimestamp(last_applied / 1e9, timezone.utc).isoformat()
                                        if last_applied is not None else None),
                    "shard_millis_behind": shard_lag},
            "shards": {"total": len(progress), "active": sum(1 for p in progress.values() if not p.closed),
                       "closed": sum(1 for p in progress.values() if p.closed)},
            "throughput": {"received_1m": snapshot.received_1m, "rows_1m": snapshot.rows_1m,
                           "rows_1h": snapshot.rows_1h},
            "counts": found,
            "tables": {**tables, "unmapped_new_tables": unmapped,
                       "columns_not_replicated": dropped_columns,
                       "listed": listed[:MAX_LISTED_TABLES],
                       "listed_truncated": len(listed) > MAX_LISTED_TABLES},
            "verify": verify_doc,
            **run.health.as_cache(),
            "headroom": {"seconds": headroom.total_seconds() if headroom is not None else None,
                         "shard": shards[0].shard_id if shards else None},
            "ledger": {"untracked_records": self._untracked_before + snapshot.totals.get("ledger_untracked", 0)},
            "invariants": {"record_balance_ok": snapshot.record_balance_ok, "record_balance": snapshot.record_balance,
                           "lww_skip_ratio_anomaly": snapshot.lww_skip_ratio_anomaly,
                           "lww_skip_ratio": snapshot.lww_skip_ratio},
            "aurora": self.aurora.as_cache(),
            "dry_run": cutback_log.dry_run_summary(last_dry_run, run.first_run_at, now),
            "sentinel": False,
            "totals": dict(snapshot.totals),
            "jobs": run.job_summary(),
            "resync": reload_doc.get("resync"),
            "return_to_dsql": reload_doc.get("return_to_dsql"),
            "baseline": {"mode": self.cfg.baseline.mode},
            "config": self._config(),
        }
        thresholds = Thresholds(lag_seconds=self.cfg.rollback.lag_threshold_seconds,
                                dlq_count=self.cfg.policy.dlq_threshold.count,
                                dry_run_days=self.cfg.rollback.dry_run_reminder_days)
        # With the canary flag of this moment: ``status`` lowers the shard lag later, not this (D86).
        doc["lag"]["canary_in_backlog"] = canary_waits_in_backlog(doc, thresholds)
        assessment = evaluate(doc, now=now, thresholds=thresholds, headroom=headroom, retention=retention.period,
                              first_run_at=run.first_run_at)
        doc["verdict"] = {"state": assessment.verdict.value,
                          "reasons": [{"verdict": r.verdict.value, "code": r.code, "message": r.message}
                                      for r in assessment.reasons]}
        self._transition(assessment, doc)
        self._heartbeat(doc, snapshot, assessment)
        extra = {
            "CanaryLagSeconds": doc["lag"].get("canary_seconds"),
            "CanaryStalled": 1.0 if canary_stalled(doc, thresholds) else 0.0,    # not a backlog (D71)
            "DlqPending": float(found["dlq_pending"]),
            "HoldCount": float(found["hold"]),
            "HoldOldestAgeSeconds": found["hold_oldest_seconds"],         # 20-11
            "IncompleteTransactions": float(found["incomplete_tx"]),
            "ChunkedRecordsWaiting": float(found["chunked_waiting"]),
            "UnmappedNewTables": float(len(unmapped)),
            "ColumnsNotReplicated": float(sum(len(columns) for columns in dropped_columns.values())),
            "InfeasibleTables": float(tables["infeasible"]),
            "StreamImpaired": 1.0 if run.health.cdc_status == "IMPAIRED" else 0.0,
            "RetentionHeadroomHours": headroom.total_seconds() / 3600 if headroom is not None else None,
            # Like the notices, not raised by a first round of verification alone (Assessment.told).
            "VerdictLevel": float(assessment.told.verdict.rank),
            "VerifyMismatchTables": float(verify_doc["mismatching"]),
            "VerifyProcessUp": _process_up(verify_doc) if self.cfg.verify.enabled else None,
        }
        run.publisher.publish(metric_values(replace(snapshot, max_millis_behind=behind), extra, now), at=now)
        run.notifications.flush()
        return doc

    def _transition(self, assessment: Assessment, doc: Optional[dict[str, Any]] = None,
                    now: Optional[datetime] = None) -> None:
        """Log every change of the verdict or its reasons, with their codes. Notify (D18):

        - BROKEN at once;
        - DEGRADED on the second DEGRADED (or worse) evaluation in a row, a minute after the first:
          a hold or a lag that clears within the minute is not news;
        - a better verdict only after a notice of a worse one was sent;
        - a reason that means a rollback would lose data when it appears under the verdict the
          subscribers were told.

        Tables not compared yet (``not_verified``) are the plan, not news: they change the line in
        the log, at INFO, and send nothing (``Assessment.told``). A notice sent for another change
        still lists them, so that a recovery's READY does not promise a rollback."""
        moment = now or _now()
        whole, assessment = assessment, assessment.told
        before = self.assessment
        self.assessment = whole
        if before is None or before.verdict is not whole.verdict or before.codes != whole.codes:
            level = {Verdict.READY: logging.INFO, Verdict.DEGRADED: logging.WARNING}.get(assessment.verdict,
                                                                                         logging.ERROR)
            if before is not None and before.told.codes == assessment.codes:
                level = logging.INFO                # only the tables not compared yet changed
            event(self.log, level, "verdict", verdict=whole.verdict.value,
                  before=before.verdict.value if before else None, codes=list(whole.codes),
                  reasons=[r.message for r in whole.reasons])
        if before is None or self._heard is None:
            self._heard = assessment.verdict
            return
        heard, verdict = self._heard, assessment.verdict
        if verdict.rank > heard.rank:
            if verdict is Verdict.DEGRADED and heard is Verdict.READY:
                if self._worse_since is None:
                    self._worse_since = moment
                    return
                if moment - self._worse_since < self._notice_after:
                    return
            self._send(f"replication {verdict.value}", f"Verdict changed from {heard.value} to {verdict.value}.",
                       whole, doc)
            self._heard, self._told, self._worse_since = verdict, True, None
            return
        self._worse_since = None
        if verdict.rank < heard.rank:
            if self._told:
                self._send(f"replication {verdict.value}", f"Verdict changed from {heard.value} to {verdict.value}.",
                           whole, doc)
            self._heard = verdict
            return
        appeared = [code for code in DATA_AT_RISK if code in assessment.codes and code not in before.codes]
        if appeared:
            self._send(f"replication {verdict.value}: {', '.join(appeared)}",
                       f"A rollback now would lose data ({', '.join(appeared)}); the verdict stays {verdict.value}.",
                       whole, doc)
            self._told = True

    def _send(self, subject: str, first: str, assessment: Assessment, doc: Optional[dict[str, Any]]) -> None:
        self.run.notify(subject, "\n".join([first, *notice_lines(assessment, doc or {},
                                                                 existing=getattr(self.cfg.target, "existing", None))]))

    def _config(self) -> dict[str, Any]:
        """What run loaded (D21): the digests of each section, when, and from which files.
        ``status`` compares them with what it loads now (``config_not_applied``)."""
        if self._config_block is None:
            configured = _configured(self.cfg)
            loaded = last_loaded()
            files = ([layer.label(loaded.base) for layer in loaded.layers]
                     if loaded is not None and loaded.config is configured else [])
            started = getattr(self.run, "started_at", None)
            self._config_block = {"digests": all_digests(configured),
                                  "loaded_at": started.isoformat() if started is not None else None, "files": files}
        return self._config_block

    def _heartbeat(self, doc: dict[str, Any], snapshot: Any, assessment: Assessment) -> None:
        """The 60-second heartbeat log (21-17). Never raises."""
        try:
            event(self.log, logging.INFO, "alive", owner=self.run.owner_id, verdict=assessment.verdict.value,
                  received_1m=snapshot.received_1m, applied_1m=snapshot.applied_1m,
                  lww_skipped_1m=snapshot.lww_skipped_1m, max_millis_behind=doc["lag"]["max_millis_behind"],
                  canary_lag_seconds=doc["lag"].get("canary_seconds"), dlq_pending=doc["counts"]["dlq_pending"],
                  hold=doc["counts"]["hold"], incomplete_tx=doc["counts"]["incomplete_tx"],
                  record_balance=snapshot.record_balance, workers=doc["process"]["workers"])
        except Exception:  # noqa: BLE001 - logging must not break replication (8-16)
            self.run.stats.count("heartbeat_log_failures")

    def restore_counters(self, previous: Optional[dict[str, Any]]) -> None:
        """Carry the untracked-record count across restarts (4-9), and the first verification
        round's start: the grace of tables not verified yet counts from it (``verify_stale``),
        and a restart of run or of its verify process started that grace over."""
        if previous:
            self._untracked_before = int((previous.get("ledger") or {}).get("untracked_records") or 0)
            self._first_round_before = _utc((previous.get("verify") or {}).get("first_round_started_at"))


def reloads(db: TargetDb, tables: Optional[Sequence[str]], *,
            read_unit: Optional[Callable[[str], Optional[systemd.UnitState]]] = None) -> dict[str, Any]:
    """The reload records as the status document carries them (D44): the trust summary of
    ``tables``, the replicated ones, with the tables that differ (``verify.mismatches``; merged
    into ``verify``; left out when ``tables`` is None), the newest resync with the rows it copied
    (``resync``) and the return to DSQL a rollback's unfreeze left (``return_to_dsql``).
    ``status`` reads the same at its own time. ``read_unit``: how a background resync's unit is
    read (systemd.read_unit)."""
    now = _now()
    newest = resync_run.current(db)
    state = resync_run.state(db, now=now, unit_active=_unit_active(newest, read_unit or systemd.read_unit))
    block = resync_run.status_block(state)
    if state.run is not None:
        rows = snapshot_progress.all_progress(db)
        block["rows"] = sum(p.rows_upserted for p in rows if p.run_id == state.run.run_id)
        # How long it has left, once it can tell (other6): absent, never null.
        left = resync_run.eta_seconds(state, rows)
        if left is not None:
            block["eta_seconds"] = left
    back = markers.return_to_dsql(db)
    found: dict[str, Any] = {
        "resync": block,
        "return_to_dsql": {"unfrozen_at": back.unfrozen_at.isoformat(), "by": back.by, "reason": back.reason}
        if back is not None else None}
    if tables is not None:
        reset = init_record.reset_at(db)
        # One read of the records for the states and the tables that differ: they agree, and the
        # verdict (verify_mismatch) judges what status --wait's end judges (verify.mismatches).
        entries = verify_log.entries(db, list(tables))
        states = trust.table_states(db, list(tables), reset_at=reset, resync=state, entries=entries)
        found["trust"] = {"tables": len(states), **trust.summary(states), **verify_mod.mismatches(entries),
                          "reset_at": reset.isoformat() if reset is not None else None}
    return found


def _unit_active(run: Optional[resync_run.ResyncRun],
                 read_unit: Callable[[str], Optional[systemd.UnitState]]) -> Optional[bool]:
    """Whether a background resync's transient unit is active; None when that is not known (no
    unit, a finished record, no systemd). A unit systemd no longer knows has ended (--collect)."""
    if run is None or run.unit is None or run.finished_at is not None:
        return None
    unit = read_unit(run.unit)
    if unit is None:
        return None
    return unit.load == "loaded" and unit.active in ("active", "activating", "reloading")


def _process_up(verify_doc: dict[str, Any]) -> Optional[float]:
    """``VerifyProcessUp``: 1 while the verification process runs, 0 while it is down; None when
    verification runs in a thread (no process to watch)."""
    child = verify_doc.get("process")
    if not isinstance(child, dict) or not child:
        return None
    return 1.0 if child.get("alive") else 0.0


def notice_lines(assessment: Assessment, doc: dict[str, Any], *, existing: Optional[str] = None) -> list[str]:
    """Each reason as a notice lists it: the reason and its code, then ``next:`` with the note
    and the commands, one per line at indent 4, as status prints them (F67). A notice is read in a
    mail client: no copy markers and no color (the screen's, ``output.copy_block``). ``existing``
    (target.existing): the notes the status screen gives on a database others use, its owner's,
    with no command dfr would run on it (NC-40, F-2)."""
    lines: list[str] = []
    for reason in assessment.reasons:
        lines.append(f"- {reason.message} [{reason.code}]")
        # Unwrapped (width None), a label's inner-colon glue is no space yet: made one here.
        lines += [unglued(line) for line in command_lines(action_for(reason.code, doc, existing=existing),
                                                          commands_for(reason.code, doc, existing=existing),
                                                          here="host", label="next:", label_indent=2, width=None,
                                                          then_label="then:", markers=False)]
    return lines


def _configured(cfg: ReplicatorConfig) -> ReplicatorConfig:
    """The configuration as the files give it: run's has the CDC stream id init recorded filled
    in, which the files may leave out, and status compares with the files."""
    loaded = last_loaded()
    if loaded is None:
        return cfg
    files = loaded.config
    filled = files.model_copy(update={"source": files.source.model_copy(
        update={"cdc_stream_id": cfg.source.cdc_stream_id})})
    return files if filled == cfg else cfg


def status_copy_path(cfg: ReplicatorConfig, environ: Optional[dict[str, str]] = None) -> Optional[Path]:
    """``<state_dir>/<instance>.status.json`` when systemd's ``STATE_DIRECTORY`` or ``DFR_STATE_DIR``
    names the state directory; None otherwise (run in a test or a terminal writes no copy)."""
    env = dict(os.environ) if environ is None else environ
    directory = env.get(STATE_DIR_ENV) or (env.get(SYSTEMD_STATE_ENV) or "").split(":")[0]
    if not directory:
        return None
    return Path(directory) / f"{instance_name(cfg)}{STATUS_COPY_SUFFIX}"


def _utc(stamp: Any) -> Optional[datetime]:
    """An ISO time of a status document; None for none or a bad one."""
    try:
        moment = datetime.fromisoformat(stamp) if isinstance(stamp, str) and stamp else None
    except ValueError:
        return None
    return moment.replace(tzinfo=timezone.utc) if moment is not None and moment.tzinfo is None else moment


def _earliest(stamp: Any, other: Optional[datetime]) -> Optional[str]:
    """The earlier of an ISO time from a document and ``other``, as ISO."""
    found = min((t for t in (_utc(stamp), other) if t is not None), default=None)
    return found.isoformat() if found is not None else None


__all__ = ["INTERVALS", "RunJobs", "STATUS_KEY", "notice_lines", "reloads", "status_copy_path"]
