# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The canary: measure end-to-end replication lag and notice when changes stop flowing
(requirements 19-6~8; design §7).

``run`` updates one DSQL row every ``evidence.canary_interval_seconds``:

    UPDATE <canary_schema>._dfr_canary SET seq = seq + 1, written_at = now() WHERE id = 1

The change travels the normal path (CDC stream, Kinesis, a worker) and the batch transaction
writes it to ``_dfr_meta.canary`` with the target's clock as ``applied_at``. Out-of-order
deliveries never move the row back: only a larger ``seq`` replaces it.

- ``canary_lag`` = ``applied_at - written_at`` of the newest canary: the replication lag at
  the moment it arrived (the RPO if DSQL failed then).
- ``canary_stalled``: a canary written successfully more than ``canary_stall_seconds`` ago has
  not reached the target. While rows are being applied and a shard is behind, the canary waits
  in that backlog: the verdict shows the lag (DEGRADED) and the log says "delayed", not BROKEN
  (``health.canary_waits_in_backlog``, D71). A failing writer (DSQL down) is reported separately
  (``canary_writer_ok``) and is not a stall: nothing new was written to wait for.

DSQL does not allow DDL and DML in one transaction, so ``ensure_table`` creates the table and
its row in two transactions. Non-admin roles can create objects only in a schema an admin
created and granted (CREATE) to them, hence ``source.canary_schema``.
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from ..errors import ReplicatorError
from ..logs import event
from ..record.decode import DecodeError, decode_value
from ..record.envelope import ChangeRecord, is_json_int
from ..runnable import dfr
from ..source.dsql_catalog import CANARY_TABLE
from ..target.db import Pending, TargetDb, as_utc, to_db_time

CANARY_ID = 1
# DSQL's now() is taken at transaction start on the DSQL side, the write start time here: an
# arrived canary covers every write started up to this much later (clock difference, latency).
_CLOCK_MARGIN = timedelta(seconds=5)
_MAX_TRACKED_WRITES = 1000


def table_name(schema: str) -> str:
    quoted = schema.replace('"', '""')
    return f'"{quoted}"."{CANARY_TABLE}"'


def table_ready(dsql: TargetDb, schema: str) -> bool:
    """For ``init``'s check phase (design S14): the DSQL canary table and its row are there. Reads
    only (information_schema, then the row), and ends with a rollback: what ``ensure_table``
    would create is said before anything is written."""
    try:
        exists = dsql.fetchone("SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
                               (schema, CANARY_TABLE))
        if exists is None:
            return False
        return dsql.fetchone(f"SELECT 1 FROM {table_name(schema)} WHERE id = %s", (CANARY_ID,)) is not None
    finally:
        dsql.rollback()


def schema_exists(dsql: TargetDb, schema: str) -> bool:
    """Whether ``schema`` is in DSQL. Reads only, and ends with a rollback: init's list of what it
    would change names the schema ``ensure_table`` creates (re-test Q-52)."""
    try:
        return dsql.fetchone("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                             (schema,)) is not None
    finally:
        dsql.rollback()


def ensure_table(dsql: TargetDb, schema: str) -> bool:
    """For ``init``'s apply phase: the DSQL canary table and its row. True when something was
    created."""
    created = False
    exists = dsql.fetchone(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s", (schema, CANARY_TABLE))
    dsql.rollback()
    if exists is None:
        if not schema_exists(dsql, schema):
            # The admin role creates it (the default setup, no DSQL SQL to run first); another role
            # cannot, and init then says what to run as admin. DDL commits on its own in DSQL.
            quoted = schema.replace('"', '""')
            dsql.execute(f'CREATE SCHEMA "{quoted}"')
            dsql.commit()
        dsql.execute(f"CREATE TABLE IF NOT EXISTS {table_name(schema)} ("
                     "id integer PRIMARY KEY, seq bigint NOT NULL, written_at timestamptz NOT NULL)")
        dsql.commit()
        created = True
    row = dsql.fetchone(f"SELECT 1 FROM {table_name(schema)} WHERE id = %s", (CANARY_ID,))
    if row is None:
        dsql.execute(f"INSERT INTO {table_name(schema)} (id, seq, written_at) VALUES (%s, 0, now())", (CANARY_ID,))
        created = True
    dsql.commit()
    return created


def write(dsql: TargetDb, schema: str) -> None:
    changed = dsql.execute(f"UPDATE {table_name(schema)} SET seq = seq + 1, written_at = now() WHERE id = %s",
                           (CANARY_ID,))
    dsql.commit()
    if changed != 1:
        raise ReplicatorError(f"the DSQL canary row {schema}.{CANARY_TABLE} id={CANARY_ID} is missing",
                              action="init creates it", commands=(dfr("init"),))


# --------------------------------------------------------------------------- target side


@dataclass(frozen=True)
class CanaryValue:
    seq: int
    written_at: datetime


def newest(records: Sequence[ChangeRecord]) -> Optional[CanaryValue]:
    """The canary value with the largest ``seq`` among a batch's canary records."""
    best: Optional[CanaryValue] = None
    for record in records:
        row = record.after
        if record.op == "d" or row is None or row.get("id") != CANARY_ID:
            continue
        seq, written = row.get("seq"), row.get("written_at")
        if not is_json_int(seq) or written is None:
            continue
        try:
            written_at = decode_value("timestamptz", written, column="written_at")
        except DecodeError:
            continue
        if not isinstance(written_at, datetime):
            continue
        if best is None or seq > best.seq:
            best = CanaryValue(int(seq), written_at)
    return best


def apply(db: TargetDb, records: Sequence[ChangeRecord]) -> bool:
    """Inside the batch transaction: keep the largest ``seq``. True when the row moved."""
    sent = send_apply(db, records)
    db.sync()
    return sent is not None and sent.rowcount > 0


def send_apply(db: TargetDb, records: Sequence[ChangeRecord]) -> Optional[Pending]:
    """``apply`` without waiting: after the sync, ``rowcount > 0`` when the row moved."""
    value = newest(records)
    if value is None:
        return None
    d = db.dialect
    table = d.meta("canary")
    written = to_db_time(value.written_at, d)
    if d.is_mysql:
        # ON DUPLICATE KEY UPDATE assigns left to right and later expressions see earlier
        # results, so seq is compared before it is assigned, last.
        return db.send(
            f"INSERT INTO {table} (`id`, `seq`, `written_at`, `applied_at`) VALUES (%s, %s, %s, UTC_TIMESTAMP(6)) "
            f"AS new ON DUPLICATE KEY UPDATE "
            f"`written_at` = IF(new.`seq` > {table}.`seq`, new.`written_at`, {table}.`written_at`), "
            f"`applied_at` = IF(new.`seq` > {table}.`seq`, new.`applied_at`, {table}.`applied_at`), "
            f"`seq` = IF(new.`seq` > {table}.`seq`, new.`seq`, {table}.`seq`)",
            (CANARY_ID, value.seq, written))
    return db.send(
        f"INSERT INTO {table} (id, seq, written_at, applied_at) VALUES (%s, %s, %s, now()) "
        "ON CONFLICT (id) DO UPDATE SET seq = EXCLUDED.seq, written_at = EXCLUDED.written_at, "
        "applied_at = EXCLUDED.applied_at WHERE canary.seq < EXCLUDED.seq",
        (CANARY_ID, value.seq, written))


@dataclass(frozen=True)
class Applied:
    seq: int
    written_at: datetime
    applied_at: datetime

    @property
    def lag_seconds(self) -> float:
        return max(0.0, (self.applied_at - self.written_at).total_seconds())


def read(db: TargetDb) -> Optional[Applied]:
    row = db.fetchone(f"SELECT seq, written_at, applied_at FROM {db.dialect.meta('canary')} WHERE id = %s",
                      (CANARY_ID,))
    if row is None or row[2] is None:
        return None
    return Applied(int(row[0]), as_utc(row[1]), as_utc(row[2]))  # type: ignore[arg-type]


@dataclass(frozen=True)
class Live:
    """The newest canary on the target, with its age on the target's clock."""

    last_lag_seconds: float          # it arrived this long after it was written
    age_seconds: float               # now - written_at

    def lag_bound(self, interval_seconds: float) -> float:
        """A lower bound of the current lag (18-2, D26). A canary is written every
        ``interval_seconds``; if none newer has arrived, the next one is already
        ``age - interval`` late. Valid while the canary writer succeeds."""
        return max(self.last_lag_seconds, self.age_seconds - interval_seconds)


def read_live(db: TargetDb) -> Optional[Live]:
    d = db.dialect
    row = db.fetchone(f"SELECT written_at, applied_at, {d.seconds_since('written_at')} FROM {d.meta('canary')} "
                      "WHERE id = %s", (CANARY_ID,))
    if row is None or row[1] is None:
        return None
    written, applied = as_utc(row[0]), as_utc(row[1])
    return Live(max(0.0, (applied - written).total_seconds()), float(row[2]))  # type: ignore[operator]


# --------------------------------------------------------------------------- run


@dataclass(frozen=True)
class CanaryState:
    enabled: bool
    lag_seconds: Optional[float]
    stalled: bool
    writer_ok: Optional[bool]          # None until the first attempt
    writer_error: Optional[str]
    seq: Optional[int]
    written_at: Optional[datetime]
    oldest_unseen_write_seconds: Optional[float]

    @property
    def lag_bound_seconds(self) -> Optional[float]:
        """A lower bound of the current lag: the last canary's lag, or longer when a write made
        since has not arrived yet (it is at least that late)."""
        known = [v for v in (self.lag_seconds, self.oldest_unseen_write_seconds) if v is not None]
        return max(known) if known else None

    def as_cache(self) -> dict[str, Any]:
        return {"canary_enabled": self.enabled, "canary_seconds": self.lag_bound_seconds,
                "canary_last_lag_seconds": self.lag_seconds, "canary_stalled": self.stalled,
                "canary_writer_ok": self.writer_ok, "canary_writer_error": self.writer_error,
                "canary_seq": self.seq,
                "canary_written_at": self.written_at.isoformat() if self.written_at else None}


class Canary:
    """Writer and checker. Called from the supervisor thread."""

    def __init__(self, *, schema: str, open_dsql: Callable[[], TargetDb], read_applied: Callable[[], Optional[Applied]],
                 enabled: bool, stall_seconds: int, log: logging.Logger,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 in_backlog: Callable[[], bool] = lambda: False) -> None:
        self.schema = schema
        self._open = open_dsql
        self._read = read_applied
        self.enabled = enabled
        self.stall = timedelta(seconds=stall_seconds)
        self.log = log
        self._now = now
        self._lock = threading.Lock()
        self._conn: Optional[TargetDb] = None
        self._writes: deque[datetime] = deque(maxlen=_MAX_TRACKED_WRITES)   # start times of successful writes
        self._writer_ok: Optional[bool] = None
        self._writer_error: Optional[str] = None
        self._failing_since: Optional[datetime] = None
        self._in_backlog = in_backlog
        self._reported: Optional[str] = None      # "backlog" or "stalled" once logged
        self.state = CanaryState(enabled, None, False, None, None, None, None, None)

    def write(self) -> None:
        """One canary update. A failure is a warning, never an error of run (19-6)."""
        if not self.enabled:
            return
        started = self._now()
        try:
            if self._conn is None:
                self._conn = self._open()
            write(self._conn, self.schema)
        except Exception as exc:  # noqa: BLE001 - DSQL being unreachable is exactly when the canary matters least
            self._drop()
            message = getattr(exc, "what", None) or str(exc) or type(exc).__name__
            with self._lock:
                first = self._writer_ok is not False
                self._writer_ok, self._writer_error = False, message[:500]
                if self._failing_since is None:
                    self._failing_since = started
            if first:
                event(self.log, logging.WARNING, "canary write failed; replication continues", error=message[:500])
            return
        with self._lock:
            if self._writer_ok is False:
                event(self.log, logging.INFO, "canary write recovered",
                      failed_for_seconds=int((started - (self._failing_since or started)).total_seconds()))
            self._writer_ok, self._writer_error, self._failing_since = True, None, None
            self._writes.append(started)

    def check(self) -> CanaryState:
        applied = self._read()
        now = self._now()
        with self._lock:
            if applied is not None:
                while self._writes and self._writes[0] <= applied.written_at + _CLOCK_MARGIN:
                    self._writes.popleft()
            oldest = self._writes[0] if self._writes else None
            unseen = (now - oldest).total_seconds() if oldest is not None else None
            stalled = self.enabled and oldest is not None and now - oldest >= self.stall
            self.state = CanaryState(self.enabled, applied.lag_seconds if applied else None, stalled, self._writer_ok,
                                     self._writer_error, applied.seq if applied else None,
                                     applied.written_at if applied else None, unseen)
        kind = None if not stalled else ("backlog" if self._in_backlog() else "stalled")
        if kind != self._reported:
            if kind == "stalled":
                event(self.log, logging.ERROR, "canary stalled: changes written to DSQL are not reaching the target",
                      oldest_unseen_seconds=int(unseen or 0),
                      last_seen_seq=applied.seq if applied else None)
            elif kind == "backlog":
                # Changes are being applied and a shard is behind: the canary waits in the backlog (D71).
                event(self.log, logging.WARNING, "canary delayed: it waits behind a backlog that is being applied",
                      oldest_unseen_seconds=int(unseen or 0),
                      last_seen_seq=applied.seq if applied else None)
            elif self._reported is not None:
                event(self.log, logging.INFO, "canary flowing again", lag_seconds=self.state.lag_seconds)
            self._reported = kind
        return self.state

    def close(self) -> None:
        self._drop()

    def _drop(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
