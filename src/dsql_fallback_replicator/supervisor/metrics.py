# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Run statistics, invariants, CloudWatch metrics and SNS notifications
(requirements 8-9, 8-16, 9-6, 14-3, 14-4, 19-9; design §7, §9.1).

``RunStats`` is written by the workers after every committed batch and every Kinesis read,
and read by the supervisor's status job. The record balance (19-9) is kept for batches read
from Kinesis: every received record ends in exactly one outcome. Reassembled and held records
(detached batches) were already counted when they arrived, so they are tracked separately.

CloudWatch and SNS are observation paths: a failure is counted, retried with a backoff and
logged, and never reaches the data path (8-16).
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional, Protocol

from ..host import parse_owner_id
from ..logs import event
from ..redact import redact

if TYPE_CHECKING:
    from ..config.model import ReplicatorConfig

# Requirement 19-9: LWW skip ratio above this multiple of its moving average is an anomaly.
LWW_ANOMALY_FACTOR = 5.0
LWW_ANOMALY_MIN_ROWS = 100          # a minute with fewer rows says nothing
LWW_ANOMALY_FLOOR = 0.01            # ratios below 1% are never anomalous
_EWMA_ALPHA = 1 / 30                # about a 30-minute moving average


@dataclass
class _Minute:
    received: int = 0
    rows: int = 0                   # applied + lww_skipped
    applied: int = 0
    lww_skipped: int = 0


@dataclass(frozen=True)
class StatsSnapshot:
    totals: Mapping[str, int]
    received_1m: int
    rows_1m: int
    rows_1h: int
    applied_1m: int
    lww_skipped_1m: int
    record_balance: int
    lww_skip_ratio_anomaly: bool
    lww_skip_ratio: Optional[float]
    lww_skip_ratio_average: Optional[float]
    max_millis_behind: Optional[int]
    last_applied_ts_ns: Optional[int]
    commit_seconds_max: float
    commit_seconds_avg: Optional[float]
    batches: int
    # Taken under the same lock as ``max_millis_behind``, so the two always agree.
    shard_millis_behind: Mapping[str, int] = field(default_factory=dict)

    @property
    def record_balance_ok(self) -> bool:
        return self.record_balance == 0

    def end_to_end_seconds(self, now: datetime) -> Optional[float]:
        if self.last_applied_ts_ns is None:
            return None
        return max(0.0, now.timestamp() - self.last_applied_ts_ns / 1e9)


class RunStats:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._totals: Counter[str] = Counter()
        self._minutes: dict[int, _Minute] = {}
        self._shard_lag: dict[str, int] = {}
        self._last_ts: Optional[int] = None
        self._commit_max = 0.0
        self._commit_sum = 0.0
        self._commit_count = 0
        self._ewma: Optional[float] = None
        self._ewma_minute: Optional[int] = None
        self._anomaly = False
        self._last_ratio: Optional[float] = None

    # ------------------------------------------------------------------ writers

    def record_batch(self, batch: Any, result: Any, seconds: float) -> None:
        """One committed batch (``Batch``, ``ApplyResult``)."""
        with self._lock:
            minute = self._minute()
            t = self._totals
            stats = batch.stats
            if batch.detached:
                t["detached_rows"] += result.rows
                t["detached_applied"] += result.winners
            else:
                t["received"] += stats.received
                t["bytes"] += stats.bytes
                t["dup_skipped"] += stats.dup_skipped
                t["dlq"] += stats.dlq
                t["fragments"] += stats.fragments
                t["chunked"] += stats.chunked
                t["canary"] += stats.canary
                t["ledger_untracked"] += stats.ledger_untracked
                t["unmapped"] += sum(stats.unmapped.values())
                t["skipped"] += sum(stats.skipped.values())
                t["applied"] += result.winners
                t["lww_skipped"] += result.lww_skipped
                t["held"] += result.held
                t["dlq"] += result.dlq_rows
                for row in (*batch.rows, *batch.reduced):
                    t[f"received_op_{row.source_op}"] += 1
                minute.received += stats.received
                minute.applied += result.winners
                minute.lww_skipped += result.lww_skipped
                minute.rows += result.winners + result.lww_skipped
            t["batches"] += 1
            t["pieces"] += result.pieces
            t["ledger_completed"] += result.ledger_completed
            if batch.last_ts_ns is not None and result.winners:
                self._last_ts = batch.last_ts_ns if self._last_ts is None else max(self._last_ts, batch.last_ts_ns)
            elif batch.detached and result.winners:
                ts = max((r.ts_ns for r in batch.rows), default=None)
                if ts is not None:
                    self._last_ts = ts if self._last_ts is None else max(self._last_ts, ts)
            self._commit_max = max(self._commit_max, seconds)
            self._commit_sum += seconds
            self._commit_count += 1

    def record_poll(self, shard_id: str, millis_behind: Optional[int]) -> None:
        if millis_behind is None:
            return
        with self._lock:
            self._shard_lag[shard_id] = millis_behind

    def forget_shard(self, shard_id: str) -> None:
        with self._lock:
            self._shard_lag.pop(shard_id, None)

    def count(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._totals[name] += amount

    # ------------------------------------------------------------------ readers

    @property
    def max_millis_behind(self) -> Optional[int]:
        with self._lock:
            return max(self._shard_lag.values(), default=None)

    def applied_recently(self) -> bool:
        """Rows were applied (or skipped as older) in this or the previous minute."""
        with self._lock:
            now = self._current_minute()
            return any(self._minutes[m].rows > 0 for m in (now, now - 1) if m in self._minutes)

    def snapshot(self) -> StatsSnapshot:
        with self._lock:
            now = self._current_minute()
            self._update_ratio(now)
            last = self._minutes.get(now - 1, _Minute())
            hour = [m for k, m in self._minutes.items() if k > now - 60]
            t = dict(self._totals)
            accounted = sum(t.get(k, 0) for k in ("applied", "lww_skipped", "held", "dlq", "dup_skipped", "fragments",
                                                  "chunked", "canary", "unmapped", "skipped"))
            commit_max, self._commit_max = self._commit_max, 0.0
            commit_avg = self._commit_sum / self._commit_count if self._commit_count else None
            self._commit_sum, self._commit_count = 0.0, 0
            return StatsSnapshot(
                totals=t,
                received_1m=last.received,
                rows_1m=last.rows,
                rows_1h=sum(m.rows for m in hour),
                applied_1m=last.applied,
                lww_skipped_1m=last.lww_skipped,
                record_balance=t.get("received", 0) - accounted,
                lww_skip_ratio_anomaly=self._anomaly,
                lww_skip_ratio=self._last_ratio,
                lww_skip_ratio_average=self._ewma,
                max_millis_behind=max(self._shard_lag.values(), default=None),
                last_applied_ts_ns=self._last_ts,
                commit_seconds_max=commit_max,
                commit_seconds_avg=commit_avg,
                batches=t.get("batches", 0),
                shard_millis_behind=dict(self._shard_lag),
            )

    # ------------------------------------------------------------------ internals

    def _current_minute(self) -> int:
        return int(self._clock() // 60)

    def _minute(self) -> _Minute:
        now = self._current_minute()
        for old in [k for k in self._minutes if k <= now - 61]:
            del self._minutes[old]
        return self._minutes.setdefault(now, _Minute())

    def _update_ratio(self, now: int) -> None:
        """Fold every complete minute into the moving average; judge the newest one first."""
        start = (now - 61) if self._ewma_minute is None else self._ewma_minute + 1
        for key in range(start, now):
            minute = self._minutes.get(key)
            self._ewma_minute = key
            if minute is None or minute.rows == 0:
                self._anomaly = False
                continue
            ratio = minute.lww_skipped / minute.rows
            self._last_ratio = ratio
            if minute.rows >= LWW_ANOMALY_MIN_ROWS:
                baseline = max(self._ewma or 0.0, LWW_ANOMALY_FLOOR)
                self._anomaly = self._ewma is not None and ratio > LWW_ANOMALY_FACTOR * baseline
                self._ewma = ratio if self._ewma is None else self._ewma + _EWMA_ALPHA * (ratio - self._ewma)
            else:
                self._anomaly = False


# --------------------------------------------------------------------------- outbound


class MetricsSink(Protocol):
    def put_metric_data(self, namespace: str, data: Sequence[Mapping[str, Any]]) -> None: ...


class Notifier(Protocol):
    def publish(self, subject: str, message: str) -> None: ...


CLOUDWATCH_BATCH = 1000     # PutMetricData accepts up to 1000 metrics per request


class CloudWatchSink:
    def __init__(self, client: Any) -> None:
        self._client = client

    def put_metric_data(self, namespace: str, data: Sequence[Mapping[str, Any]]) -> None:
        for start in range(0, len(data), CLOUDWATCH_BATCH):
            self._client.put_metric_data(Namespace=namespace, MetricData=list(data[start:start + CLOUDWATCH_BATCH]))


class SnsNotifier:
    def __init__(self, client: Any, topic_arn: str) -> None:
        self._client = client
        self._topic = topic_arn

    def publish(self, subject: str, message: str) -> None:
        self._client.publish(TopicArn=self._topic, Subject=sns_subject(subject), Message=redact(message))


def sns_subject(subject: str) -> str:
    """SNS rejects the whole message unless the subject is printable ASCII without line breaks
    and shorter than 100 characters, so anything else is replaced and the rest cut off."""
    return "".join(c if " " <= c <= "~" else "?" for c in redact(subject))[:99]


def page(cfg: "ReplicatorConfig", owner_id: str, subject: str, message: str) -> tuple[str, str]:
    """The subject and body of a notification, naming the fallback it is about: several can
    share one SNS topic, and "replication BROKEN" alone does not say which one to look at. The
    subject starts with the CDC stream id; the body says where the replicator is and what it
    replicates into, and ends with where to look."""
    instance = parse_owner_id(owner_id)[0]
    target = cfg.target
    into = f"{target.engine} {target.host}:{target.effective_port}"
    if target.engine == "aurora-postgresql":
        into += f"/{target.database}"
    # Before the replicator has read the recorded stream, a file that leaves the id out has none to
    # name.
    stream = cfg.source.cdc_stream_id
    where = (f"the replicator on {instance}: DSQL cluster {cfg.source.cluster_id}"
             + (f" (CDC stream {stream})" if stream else "") + f" into {into}")
    return f"dfr {stream or cfg.source.cluster_id}: {subject}", f"{where}\n\n{message}\n\nDetails: dfr status on {instance}"


@dataclass
class _Isolated:
    """Failure bookkeeping for one observation path (8-16)."""

    name: str
    log: logging.Logger
    clock: Callable[[], float]
    warn_after: float = 300.0
    failures: int = 0
    failing_since: Optional[float] = None
    next_attempt: float = 0.0
    last_warning: Optional[float] = None
    delay: float = 0.0

    def ready(self) -> bool:
        return self.clock() >= self.next_attempt

    def succeeded(self) -> None:
        if self.failing_since is not None:
            event(self.log, logging.INFO, f"{self.name} recovered", failures=self.failures)
        self.failing_since, self.delay, self.next_attempt = None, 0.0, 0.0

    def failed(self, exc: BaseException) -> None:
        now = self.clock()
        self.failures += 1
        if self.failing_since is None:
            self.failing_since = now
        self.delay = min(600.0, max(30.0, self.delay * 2))
        self.next_attempt = now + self.delay
        if now - self.failing_since >= self.warn_after and (
                self.last_warning is None or now - self.last_warning >= self.warn_after):
            self.last_warning = now
            event(self.log, logging.WARNING, f"{self.name} failing", error=str(exc)[:500], failures=self.failures,
                  failing_for_seconds=int(now - self.failing_since))
        else:
            event(self.log, logging.DEBUG, f"{self.name} failed", error=str(exc)[:500])


class MetricsPublisher:
    def __init__(self, sink: Optional[MetricsSink], namespace: str, dimensions: Mapping[str, str],
                 log: logging.Logger, clock: Callable[[], float] = time.monotonic) -> None:
        self._sink = sink
        self._namespace = namespace
        self._dimensions = [{"Name": k, "Value": v} for k, v in dimensions.items()]
        self.state = _Isolated("metrics publish", log, clock)

    @property
    def enabled(self) -> bool:
        return self._sink is not None

    def publish(self, values: Mapping[str, tuple[float, str]], at: Optional[datetime] = None) -> bool:
        if self._sink is None or not self.state.ready():
            return False
        moment = at or datetime.now(timezone.utc)
        data = [{"MetricName": name, "Dimensions": self._dimensions, "Timestamp": moment, "Value": float(value),
                 "Unit": unit} for name, (value, unit) in sorted(values.items())]
        try:
            self._sink.put_metric_data(self._namespace, data)
        except Exception as exc:  # noqa: BLE001 - observation must not break replication (8-16)
            self.state.failed(exc)
            return False
        self.state.succeeded()
        return True


class NotificationQueue:
    """SNS messages with retry: kept until sent, oldest dropped beyond ``limit``."""

    def __init__(self, notifier: Optional[Notifier], log: logging.Logger, *, limit: int = 20,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self._notifier = notifier
        self._log = log
        self._lock = threading.Lock()
        self._pending: deque[tuple[str, str]] = deque()
        self._limit = limit
        self.dropped = 0
        self.state = _Isolated("SNS notification", log, clock)

    def send(self, subject: str, message: str) -> None:
        if self._notifier is None:
            return
        with self._lock:
            self._pending.append((subject, message))
            while len(self._pending) > self._limit:
                self._pending.popleft()
                self.dropped += 1
        self.flush()

    def flush(self) -> None:
        if self._notifier is None or not self.state.ready():
            return
        while True:
            with self._lock:
                if not self._pending:
                    return
                subject, message = self._pending[0]
            try:
                self._notifier.publish(subject, message)
            except Exception as exc:  # noqa: BLE001 - observation must not break replication (8-16)
                self.state.failed(exc)
                return
            self.state.succeeded()
            with self._lock:
                if self._pending and self._pending[0] == (subject, message):
                    self._pending.popleft()

    @property
    def pending(self) -> int:
        with self._lock:
            return len(self._pending)


def metric_values(snapshot: StatsSnapshot, extra: Mapping[str, Optional[float]], now: datetime
                  ) -> dict[str, tuple[float, str]]:
    """The per-minute CloudWatch datums (14-3, 19-9). ``extra`` values of None are left out."""
    values: dict[str, tuple[float, str]] = {
        "Alive": (1, "Count"),
        "ReceivedRecords": (snapshot.received_1m, "Count"),
        "AppliedRows": (snapshot.applied_1m, "Count"),
        "LwwSkippedRows": (snapshot.lww_skipped_1m, "Count"),
        "RecordBalance": (abs(snapshot.record_balance), "Count"),
        "LwwSkipRatioAnomaly": (1 if snapshot.lww_skip_ratio_anomaly else 0, "Count"),
        "CommitSecondsMax": (snapshot.commit_seconds_max, "Seconds"),
    }
    if snapshot.commit_seconds_avg is not None:
        values["CommitSecondsAverage"] = (snapshot.commit_seconds_avg, "Seconds")
    if snapshot.max_millis_behind is not None:
        values["MillisBehindLatest"] = (snapshot.max_millis_behind, "Milliseconds")
    lag = snapshot.end_to_end_seconds(now)
    if lag is not None:
        values["EndToEndLagSeconds"] = (lag, "Seconds")
    units = {"CanaryLagSeconds": "Seconds", "HoldOldestAgeSeconds": "Seconds", "RetentionHeadroomHours": "None"}
    for name, value in extra.items():
        if value is not None:
            values[name] = (value, units.get(name, "Count"))
    return values


__all__ = ["CloudWatchSink", "MetricsPublisher", "MetricsSink", "NotificationQueue", "Notifier", "RunStats",
           "SnsNotifier", "StatsSnapshot", "metric_values"]
