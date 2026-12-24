# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Apply one batch: one target transaction, or isolated pieces when a record fails
(requirements 7-1, 7-3, 7-7, 7-10, 8-1~6, 20-6~10; design §3.3, §3.9, §3.10).

    BEGIN
      0a. session settings still hold          (otherwise re-apply, 20-4)
      0b. lease row, shared lock               (otherwise LeaseLost / Frozen, 3-14)
      1.  last piece of a reassembled record: claim its buffer rows (AlreadyConsumed, design §3.6)
      1b. last piece: fragments and chunked main records (before the watermarks, as a claim, D85)
      2.  watermark conditional upsert         -> winners
      3.  per table: deletes, then upserts     (winners only; delete-then-insert after a UNIQUE conflict)
      4.  (none: a hold a winner supersedes is removed by the hold retrier, 20-10, design D79)
      --- last piece only ---
      6.  (fragments: 1b)
      7.  dead letters, holds                  (a hold retry settles first: hold.settle)
      8.  tx_ledger                            (19-1)
      9.  canary                               (19-8)
      10. checkpoint
    COMMIT

The statements are built before the first one is sent, so the transaction (and the row locks
it takes) is open only for the database work. On PostgreSQL they go in three pipelined groups
(D73): 0a, 0b and 2, then 3, 4 and the ledger read, then the ledger write, 9 and 10. Each group
costs one round trip, and with it one wait for the interpreter lock, instead of one per
statement. Under load the transaction otherwise sat ``idle in transaction`` between statements
while other workers waited on its locks. MySQL runs the same steps one statement at a time.

Failures are classified (``apply/errors.py``):
- transient: retry the same piece after a backoff; lost connections retry without limit,
  other errors are promoted to permanent after ``max_retries``.
- hold (non-PK UNIQUE): retry the table with delete-then-insert (an in-batch swap, 20-6a);
  if it still conflicts, bisect and hold the conflicting record (20-6b).
- permanent: bisect; a single failing record goes to the dead-letter queue (8-5).
- fatal: raise.

Only the last piece moves the checkpoint, so a crash between pieces re-reads the batch and
every committed row loses LWW to itself (7-7). A commit whose outcome is unknown needs no
special handling for the same reason.

When the target rejects a column or table it does not have (17-11-2), ``on_catalog_error``
re-reads the target catalog and returns the batch rebuilt with the new mapping; the batch is
then applied once more from the start. Pieces committed before that lose LWW to themselves.
"""

from __future__ import annotations

import os
import re
import threading
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from ..backoff import Backoff
from ..errors import ReplicatorError
from ..mapping.model import MappingSet, TableMapping
from ..meta import checkpoint, dlq, fragments, hold, ledger, lease
from ..meta.dlq import DeadLetter
from ..meta.hold import HeldRecord
from ..runnable import dfr, dlq_list_command, start_commands, tables_command
from ..supervisor import canary, watchdog
from ..supervisor.metrics import RunStats
from ..supervisor.supervisor import StopJobs
from ..target.db import TargetDb
from ..target.pool import TargetPool, apply_session, session_check_sql, session_problems
from . import lww
from .batch import Batch, RowChange
from .errors import Classified, ErrorClass, FatalApplyError, classify
from .sql import (
    Statement,
    delete_statements,
    excluded_values_statement,
    existing_keys_statement,
    insert_statements,
    insert_with_excluded,
    update_statement,
    upsert_statements,
)

KillPoint = Callable[[str], None]


class SimulatedCrash(BaseException):
    """Raised by test kill points. BaseException so no handler swallows it."""


class StopRequested(StopJobs):
    """run is stopping during a retry wait; the batch was not committed and will be read again."""


class _CatalogChanged(Exception):
    """The target rejected a column or table: re-read its catalog, rebuild, apply again."""

    def __init__(self, classified: Classified) -> None:
        super().__init__(classified.message)
        self.classified = classified


class DlqThresholdExceeded(ReplicatorError):
    """Too many dead letters: stop instead of accumulating damage (8-6)."""


def env_kill_point(name: str) -> None:
    """``DFR_TEST_KILL_AT=<name>`` ends the process at that point (fault-injection tests, 16-6)."""
    if os.environ.get("DFR_TEST_KILL_AT") == name:
        os._exit(137)


@dataclass(frozen=True)
class RetryPolicy:
    base_seconds: float = 0.5
    cap_seconds: float = 60.0
    max_retries: int = 10


@dataclass(frozen=True)
class DlqThreshold:
    count: int = 10
    ratio_1h: float = 0.001


@dataclass(frozen=True)
class ApplyResult:
    rows: int
    winners: int
    upserts: int
    deletes: int
    dlq: int
    held: int
    fragments: int
    pieces: int
    dlq_rows: int = 0
    ledger_completed: int = 0
    lww_skipped: int = 0            # counted per committed piece: rows == winners + lww_skipped + held + dlq_rows
    canary: bool = False            # _dfr_meta.canary moved


@dataclass
class _State:
    batch: Batch
    holds: Optional[dict[int, HeldRecord]]          # hold retry: entry index -> hold row
    hold_timeout: timedelta
    stream_position: Optional[datetime] = None      # hold retry: stream time for the timeout (D22)
    superseded: tuple[HeldRecord, ...] = ()         # hold retry: holds removed without being applied (D79)
    catalog_refreshed: bool = True                  # False: a catalog error triggers one refresh (17-11-2)
    poison: list[tuple[RowChange, Classified]] = field(default_factory=list)
    held: list[tuple[RowChange, Classified]] = field(default_factory=list)
    delete_then_insert: set[str] = field(default_factory=set)
    winners: int = 0
    losers: int = 0
    upserts: int = 0
    deletes: int = 0
    dead: int = 0
    fragments: int = 0
    pieces: int = 0
    ledger_completed: int = 0
    canary: bool = False


class _ReceivedWindow:
    """Records received in the last hour, for the DLQ ratio threshold."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[int, int] = {}

    def add(self, count: int) -> None:
        minute = int(self._clock() // 60)
        with self._lock:
            self._buckets[minute] = self._buckets.get(minute, 0) + count
            for old in [m for m in self._buckets if m <= minute - 60]:
                del self._buckets[old]

    def total(self) -> int:
        minute = int(self._clock() // 60)
        with self._lock:
            return sum(v for m, v in self._buckets.items() if m > minute - 60)


_MYSQL_KEY = re.compile(r"for key '([^']+)'")


class Applier:
    def __init__(self, pool: TargetPool, owner_id: Optional[str], mappings: Callable[[], MappingSet], *,
                 kill_point: KillPoint = env_kill_point, retry: RetryPolicy = RetryPolicy(),
                 dlq_threshold: Optional[DlqThreshold] = DlqThreshold(), hold_timeout_seconds: int = 3600,
                 stop: Optional[threading.Event] = None,
                 sleep: Callable[[float], None] = time.sleep, stats: Optional[RunStats] = None,
                 on_catalog_error: Optional[Callable[[Batch], Optional[Batch]]] = None) -> None:
        self.pool = pool
        self.owner_id = owner_id
        self._mappings = mappings
        self._kill = kill_point
        self._retry = retry
        self._dlq_threshold = dlq_threshold
        self._hold_timeout = timedelta(seconds=hold_timeout_seconds)
        self.stats = stats
        self._on_catalog_error = on_catalog_error
        self._stop = stop
        self._sleep = sleep
        self._received = _ReceivedWindow()

    # ------------------------------------------------------------------ entry points

    def apply(self, batch: Batch) -> ApplyResult:
        """Raises ``fragments.AlreadyConsumed`` when another worker processed the same
        reassembled record first; nothing of this batch is committed then."""
        if not batch.detached:
            self._received.add(batch.stats.received)
        return self._apply(batch, None)

    def retry_holds(self, batch: Batch, holds: Sequence[HeldRecord], *, stream_position: Optional[datetime] = None,
                    superseded: Sequence[HeldRecord] = ()) -> ApplyResult:
        """Apply held records again (20-7). ``batch`` was built from ``holds`` in the same order.
        A hold that still conflicts is dead-lettered once ``stream_position`` (every open shard
        read up to this arrival time; None: unknown, no timeout) is the hold timeout past it.
        ``superseded`` holds lost to an applied record already: removed in the same transaction,
        without being built or applied (20-10, D79)."""
        return self._apply(batch, dict(enumerate(holds)), stream_position, tuple(superseded))

    def _apply(self, batch: Batch, holds: Optional[dict[int, HeldRecord]],
               stream_position: Optional[datetime] = None, superseded: tuple[HeldRecord, ...] = ()) -> ApplyResult:
        started = time.monotonic()
        refresh = self._on_catalog_error
        while True:
            try:
                result = self._run(_State(batch, holds, self._hold_timeout, stream_position,
                                          catalog_refreshed=refresh is None, superseded=superseded))
                break
            except _CatalogChanged as changed:
                assert refresh is not None
                rebuilt = refresh(batch)
                refresh = None
                if rebuilt is None:
                    raise FatalApplyError(
                        f"the target rejected a batch: {changed.classified.code}",
                        why=f"{changed.classified.message}; the target catalog could not be re-read",
                        action="check that the target tables and columns match the mapping",
                        commands=(tables_command(),),
                    ) from None
                batch = rebuilt
        if self.stats is not None:
            self.stats.record_batch(batch, result, time.monotonic() - started)
        return result

    def record_caught_up(self, shard_id: str, moment: datetime) -> None:
        """Idle shards: move ``caught_up_at`` forward in a short lease-checked transaction (design §3.12)."""
        assert self.owner_id is not None, "only the replicator moves checkpoints"
        with self.pool.connection() as db:
            lease.check_for_batch(db, self.owner_id)
            checkpoint.advance(db, shard_id, self.owner_id, sequence_number=None, last_ts_ns=None,
                               last_arrival_at=None, caught_up_at=moment, closed=False)
            db.commit()

    def _run(self, state: _State) -> ApplyResult:
        self._isolate(state, list(state.batch.rows), last=True)
        if state.dead:
            self._check_dlq_threshold()
        skipped = len(state.superseded)                 # lost to the watermark, as LWW losers do
        return ApplyResult(rows=len(state.batch.rows) + skipped, winners=state.winners, upserts=state.upserts,
                           deletes=state.deletes, dlq=state.dead, held=len(state.held),
                           fragments=state.fragments, pieces=state.pieces, dlq_rows=len(state.poison),
                           ledger_completed=state.ledger_completed, lww_skipped=state.losers + skipped,
                           canary=state.canary)

    # ------------------------------------------------------------------ isolation

    def _isolate(self, state: _State, rows: list[RowChange], last: bool) -> None:
        failure = self._attempt(state, rows, last)
        if failure is None:
            return
        classified, exc = failure
        if classified.cls is ErrorClass.HOLD:
            table = self._conflict_table(exc, rows)
            if table is not None and table not in state.delete_then_insert:
                state.delete_then_insert.add(table)        # an in-batch swap resolves this way (20-6a)
                self._isolate(state, rows, last)
                return
        if not rows:
            raise FatalApplyError(
                "a batch cannot be committed even without its rows",
                why=f"{classified.code}: {classified.message}",
                action="the state store write failed: check the target's free space and the _dfr_meta tables",
            )
        if len(rows) == 1:
            if classified.cls is ErrorClass.HOLD:
                state.held.append((rows[0], classified))     # retried until a change frees the value (20-6b)
            else:
                state.poison.append((rows[0], classified))   # dead-lettered with the last piece (8-5)
            if last:
                self._isolate(state, [], last=True)
            return
        middle = len(rows) // 2
        self._isolate(state, rows[:middle], last=False)
        self._isolate(state, rows[middle:], last=last)

    def _attempt(self, state: _State, rows: list[RowChange], last: bool) -> Optional[tuple[Classified, Exception]]:
        """Commit one piece, retrying transient errors. Returns a hold or permanent failure."""
        backoff = Backoff(self._retry.base_seconds, self._retry.cap_seconds)
        attempts = 0
        while True:
            if self._stop is not None and self._stop.is_set():
                raise StopRequested("stopping")
            try:
                with self.pool.connection() as db:
                    self._transaction(db, state, rows, last)
                return None
            except (lease.LeaseLostError, lease.FrozenError, fragments.AlreadyConsumed, hold.HoldsBusy):
                raise
            except Exception as exc:  # noqa: BLE001 - classified below
                classified = classify(exc)
                if classified.catalog_refresh and not state.catalog_refreshed:
                    raise _CatalogChanged(classified) from exc
                if classified.failover:
                    self.pool.discard_all()
                if classified.cls is ErrorClass.TRANSIENT:
                    if not classified.connection:
                        attempts += 1
                        if attempts > self._retry.max_retries:
                            return classified.promoted(), exc
                    self._wait(backoff.next_delay())
                    continue
                if classified.cls is ErrorClass.FATAL:
                    if isinstance(exc, ReplicatorError):
                        raise
                    raise FatalApplyError(
                        f"the target rejected a batch: {classified.code}",
                        why=classified.message,
                        action="retrying or skipping one record cannot fix it: check the target's schema, "
                               "privileges and session settings",
                    ) from exc
                return classified, exc

    def _wait(self, seconds: float) -> None:
        watchdog.note_wait("retry backoff")
        if self._stop is not None:
            if self._stop.wait(seconds):
                raise StopRequested("stopping")
        else:
            self._sleep(seconds)

    def _conflict_table(self, exc: Exception, rows: Sequence[RowChange]) -> Optional[str]:
        tables = {r.table_key for r in rows}
        diag = getattr(exc, "diag", None)
        if diag is not None and getattr(diag, "table_name", None):
            key = f"{diag.schema_name}.{diag.table_name}"
            return key if key in tables else None
        match = _MYSQL_KEY.search(str(exc))
        if match and "." in match.group(1):
            name = match.group(1).split(".", 1)[0]
            candidates = [t for t in tables if t.split(".", 1)[1] == name]
            return candidates[0] if len(candidates) == 1 else None
        return None

    # ------------------------------------------------------------------ one transaction

    def _transaction(self, db: TargetDb, state: _State, rows: list[RowChange], last: bool) -> None:
        for _ in range(2):
            try:
                self._transaction_once(db, state, rows, last)
                return
            except _SessionReset:
                db.rollback()
                apply_session(db, self.pool.settings)   # raises if the settings cannot be restored
        raise FatalApplyError("the replication session settings do not hold after re-applying them")

    def _transaction_once(self, db: TargetDb, state: _State, rows: list[RowChange], last: bool) -> None:
        batch = state.batch
        mappings = self._mappings()
        settings = self.pool.settings
        # Before the first statement: everything that does not depend on a result (D73).
        planned = self._plan_rows(db, mappings, rows, state.delete_then_insert)
        tag = str(uuid.uuid4())
        dead = stored = completed = 0
        sent_canary = sent_checkpoint = None
        claims = last and bool(batch.claims)
        pieces = last and bool(batch.fragments or batch.chunked)    # fragment_buffer rows to store
        with db.pipeline():
            session = db.send(session_check_sql(settings), fetch=True)
            held = db.send(*lease.batch_lease_statement(db, self.owner_id), fetch=True) if self.owner_id else None
            # With the lease check when nothing has to come between them (PostgreSQL); the upsert
            # inserts nothing unless the lease is ours, so a lost lease takes no watermark lock.
            early = not db.dialect.is_mysql and self.owner_id is not None and not claims and not pieces
            watermarks = lww.send_watermarks(db, rows, writer_tag=tag, lease_owner=self.owner_id) if early else None
            db.sync()
            if session_problems(db, settings, session.rows[0] if session.rows else None):
                raise _SessionReset()
            if held is not None and not held.rows:
                lease.raise_not_held(db)
            if self.owner_id is None:
                lease.check_writer(db, None)        # a side writer (snapshot): only the freeze
            if claims:
                # Before the watermarks, so a second worker with the same record waits here
                # instead of after its writes.
                arrival = batch.entries[0].arrival if batch.release_fragments else datetime.now(timezone.utc)
                fragments.claim(db, batch.claims, batch.release_fragments, arrival)
            if pieces:
                # Before the watermarks too: a claim locks the buffer rows, then the watermark of its
                # record's key. A worker storing a duplicate piece of that chunk after taking the
                # same watermark waited on the claim's deleted row while the claim waited on it.
                stored = fragments.store(db, batch)
            if watermarks is None:
                watermarks = lww.send_watermarks(db, rows, writer_tag=tag)
                db.sync()
            winners = watermarks.winners()
            winning = [row for row in rows if (row.table_key, row.pk) in winners]
            upserts, deletes = self._write_rows(db, mappings, winning, state.delete_then_insert,
                                                planned if len(winning) == len(rows) else None)
            if last:
                letters, retained = self._dead_letters(state)
                if state.holds is None:
                    dead = dlq.insert(db, batch.shard_id, [letter for _, letter in letters])
                    hold.insert(db, [(r.table_key, r.pk, r.ts_ns, batch.entries[r.entry].raw_text(), c.code)
                                     for r, c in state.held])
                else:
                    keep = {state.holds[i].id for i in retained}
                    replaced = hold.settle(db, [h for h in state.holds.values() if h.id in keep],
                                           [h for h in state.holds.values() if h.id not in keep]
                                           + list(state.superseded))
                    # a hold a worker replaced, or a newer applied record superseded, meanwhile: its
                    # old record is not dead-lettered
                    dead = dlq.insert(db, batch.shard_id, [letter for entry, letter in letters
                                                           if state.holds[entry].id not in replaced])
                # side writers (replays) only update transactions the ledger still tracks
                open_missing = self.owner_id is not None
                sent_ledger = ledger.send_open(db, batch.ledger, open_missing=open_missing)
                if sent_ledger is not None:
                    db.sync()
                completed = ledger.merge(db, batch.ledger, sent_ledger, open_missing=open_missing)
                sent_canary = canary.send_apply(db, batch.canary) if batch.canary else None
                for write in batch.writes:
                    write(db)
                if batch.last_sequence is not None or batch.closes_shard or batch.caught_up_at is not None:
                    assert self.owner_id is not None, "only the replicator moves checkpoints"
                    sent_checkpoint = checkpoint.send_advance(
                        db, batch.shard_id, self.owner_id, sequence_number=batch.last_sequence,
                        last_ts_ns=batch.last_ts_ns, last_arrival_at=batch.last_arrival_at,
                        caught_up_at=batch.caught_up_at, closed=batch.closes_shard)
        if sent_checkpoint is not None:
            checkpoint.check_advanced(sent_checkpoint, batch.shard_id)
        moved_canary = sent_canary is not None and sent_canary.rowcount > 0
        self._kill("before_commit")
        db.commit()
        self._kill("after_commit")
        state.pieces += 1
        state.winners += len(winning)
        state.losers += len(rows) - len(winning)
        state.canary = state.canary or moved_canary
        state.upserts += upserts
        state.deletes += deletes
        state.dead += dead
        state.fragments += stored
        state.ledger_completed += completed

    def _dead_letters(self, state: _State) -> tuple[list[tuple[int, DeadLetter]], list[int]]:
        """Dead letters of the batch (with their entry index) and the hold-retry entries that stay held."""
        batch = state.batch
        letters = [(i.entry, DeadLetter(batch.entries[i.entry], i.error_class, i.error_code, i.message, i.table_key,
                                        i.pk, i.ts_ns)) for i in batch.dlq_items]
        for row, classified in state.poison:
            letters.append((row.entry, DeadLetter(batch.entries[row.entry], classified.cls.value, classified.code,
                                                  classified.message, row.table_key, row.pk, row.ts_ns)))
        retained: list[int] = []
        position = state.stream_position
        for row, classified in state.held:
            if state.holds is None:
                continue
            held = state.holds[row.entry]
            if position is not None and position - held.held_since >= state.hold_timeout:
                letters.append((row.entry, DeadLetter(
                    batch.entries[row.entry], "unique_conflict_timeout", classified.code,
                    f"held since {held.held_since.isoformat()}, every shard read up to {position.isoformat()}: "
                    f"{classified.message}", row.table_key, row.pk, row.ts_ns, attempts=held.attempts + 1)))
            else:
                retained.append(row.entry)
        return letters, retained

    # ------------------------------------------------------------------ data rows

    def _plan_rows(self, db: TargetDb, mappings: MappingSet, rows: list[RowChange],
                   delete_then_insert: set[str]) -> dict[str, list[Statement]]:
        """The plain deletes and upserts of every table, for the usual case that every row wins.
        Built before the transaction opens; tables that need reads in between are left out."""
        by_table, targets = self._by_table(mappings, rows)
        planned: dict[str, list[Statement]] = {}
        for table_key, group in by_table.items():
            mapping = targets[table_key]
            if table_key in delete_then_insert or (db.dialect.is_mysql and mapping.upsert_strategy == "separate"):
                continue
            gone = [r for r in group if r.op == "delete"]
            kept = [r for r in group if r.op == "upsert"]
            planned[table_key] = (delete_statements(db.dialect, mapping, gone)
                                  + (upsert_statements(db.dialect, mapping, kept) if kept else []))
        return planned

    @staticmethod
    def _by_table(mappings: MappingSet, rows: list[RowChange]) -> tuple[dict[str, list[RowChange]],
                                                                         dict[str, TableMapping]]:
        by_table: dict[str, list[RowChange]] = defaultdict(list)
        for row in rows:
            by_table[row.table_key].append(row)
        targets = {m.target_key: m for m in mappings.tables.values() if m.replicable}
        for table_key in by_table:
            if table_key not in targets:
                raise RuntimeError(f"no replicable mapping for target table {table_key}; rebuild the batch")
        return by_table, targets

    def _write_rows(self, db: TargetDb, mappings: MappingSet, rows: list[RowChange], delete_then_insert: set[str],
                    planned: Optional[dict[str, list[Statement]]] = None) -> tuple[int, int]:
        """``planned``: statements built before the transaction for exactly these rows."""
        by_table, targets = self._by_table(mappings, rows)
        upserts = deletes = 0
        for table_key in sorted(by_table):
            mapping = targets[table_key]
            group = by_table[table_key]
            gone = [r for r in group if r.op == "delete"]
            kept = [r for r in group if r.op == "upsert"]
            if table_key in delete_then_insert:
                self._delete_then_insert(db, mapping, gone, kept)
            elif kept and db.dialect.is_mysql and mapping.upsert_strategy == "separate":
                # Deletes first: they can free UNIQUE values that upserts in the same batch reuse.
                for statement in delete_statements(db.dialect, mapping, gone):
                    _run(db, statement)
                self._separate(db, mapping, kept)
            else:
                statements = planned.get(table_key) if planned is not None else None
                if statements is None:      # deletes first, as above
                    statements = (delete_statements(db.dialect, mapping, gone)
                                  + (upsert_statements(db.dialect, mapping, kept) if kept else []))
                for statement in statements:
                    db.send(statement.sql, statement.params)
            upserts += len(kept)
            deletes += len(gone)
        return upserts, deletes

    def _separate(self, db: TargetDb, mapping: TableMapping, rows: list[RowChange]) -> None:
        """MySQL with a non-PK UNIQUE key: ON DUPLICATE KEY could update the row that owns the
        UNIQUE value instead of ours (11-5), so update existing keys and insert the rest.

        Existence is asked per row so MySQL's collation decides key equality, and the locking
        read sees the latest committed row. Correctness over round trips (1.1.1)."""
        inserts: list[RowChange] = []
        for row in rows:
            probe = existing_keys_statement(db.dialect, mapping, [row])
            if db.fetchone(probe.sql, probe.params) is not None:
                _run(db, update_statement(db.dialect, mapping, row))
            else:
                inserts.append(row)
        for statement in insert_statements(db.dialect, mapping, inserts):
            _run(db, statement)

    def _delete_then_insert(self, db: TargetDb, mapping: TableMapping, gone: list[RowChange],
                            kept: list[RowChange]) -> None:
        """Rows that exchange UNIQUE values within one batch (20-6a). Excluded-column values are
        read before the delete and written back, so the rows keep them (6-9)."""
        preserved: list[Optional[tuple[object, ...]]] = []
        for row in kept:
            if mapping.excluded_columns:
                probe = excluded_values_statement(db.dialect, mapping, row)
                found = db.fetchone(probe.sql, probe.params)
                # MySQL Connector returns SET columns as Python sets; bind them back as text.
                preserved.append(tuple(",".join(sorted(v)) if isinstance(v, set) else v for v in found)
                                 if found is not None else None)
            else:
                preserved.append(None)
        for statement in delete_statements(db.dialect, mapping, gone + kept):
            _run(db, statement)
        fresh = [row for row, values in zip(kept, preserved) if values is None]
        for row, values in zip(kept, preserved):
            if values is not None:
                _run(db, insert_with_excluded(db.dialect, mapping, row, values))
        for statement in insert_statements(db.dialect, mapping, fresh):
            _run(db, statement)

    # ------------------------------------------------------------------ DLQ threshold

    def _check_dlq_threshold(self) -> None:
        threshold = self._dlq_threshold
        if threshold is None:
            return
        with self.pool.connection() as db:
            # A resync's dead letters (shard snapshot) are not run's to stop for: the resync
            # reports them, and status and rollback count every one (D45).
            pending = dlq.pending_count(db, include_snapshot=False)
            recent = dlq.recent_count(db)
        check_dlq_threshold(threshold, pending, recent, self._received.total())


# The remedy of too many dead letters: see them, fix the cause, replay them, then start replication.
DLQ_THRESHOLD_ACTION = ("see them and fix the cause, then replay them and start replication (runbook, Dead "
                        "letters); raise policy.dlq_threshold only once the cause is understood")
DLQ_THRESHOLD_COMMANDS = (dlq_list_command(), dfr("admin", "dlq", "replay", "--all"), *start_commands())
_DLQ_WHY = "records that cannot be applied keep arriving; continuing would let the target drift silently"


def check_dlq_threshold(threshold: DlqThreshold, pending: int, recent: int, received_last_hour: int) -> None:
    """Raise when dead letters pile up (8-6). The ratio needs enough volume to mean anything."""
    if pending >= threshold.count:
        raise DlqThresholdExceeded(
            f"{pending} dead-letter records are pending (threshold {threshold.count})",
            why=_DLQ_WHY, action=DLQ_THRESHOLD_ACTION, commands=DLQ_THRESHOLD_COMMANDS)
    minimum = int(1 / threshold.ratio_1h)
    if received_last_hour >= minimum and recent / received_last_hour > threshold.ratio_1h:
        raise DlqThresholdExceeded(
            f"{recent} of {received_last_hour} records in the last hour were dead-lettered "
            f"(threshold {threshold.ratio_1h:.3%})",
            why=_DLQ_WHY, action=DLQ_THRESHOLD_ACTION, commands=DLQ_THRESHOLD_COMMANDS)


class _SessionReset(Exception):
    """The session settings did not hold: roll back, re-apply them, run the transaction again."""


def _run(db: TargetDb, statement: Statement) -> int:
    return db.execute(statement.sql, statement.params)
