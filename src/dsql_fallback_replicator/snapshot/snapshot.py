# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reload tables from Aurora DSQL into the target (requirements 12-1~6; design §12, D45).

Two phases per table, each a sequence of chunks, each chunk applied in pieces of at most
``PIECE_ROWS`` rows, its progress written with the last piece (12-6-2), so an interrupted
snapshot resumes where it stopped:

1. delete: walk the target's keys in target key order, ask DSQL which still exist, and delete
   the others as changes with ``ts_ns = T`` (tombstones). First, so that the UNIQUE values of
   target rows DSQL no longer has are free before DSQL's rows need them (A5);
2. upsert: read the next rows in DSQL key order (keyset, composite keys included) and apply
   them as changes with ``ts_ns = T``.

At the table's end its holds (rows a UNIQUE value still blocks, run's and its own) are retried
once, with no stream position, so none times out there; those still held start their timeout
again, as the value may be freed only by changes after the reload (D45). Only then is the row
done: until it is, run's hold retrier times none of the table's holds out.

``T`` is DSQL's clock read in a transaction of its own *before* the chunk's read transaction,
minus a margin (D15): every change the read did not see then has a commit time above ``T``, and
its CDC record wins against the snapshot. Writes go through the normal applier, so the watermark
decides: a snapshot never overwrites or deletes a row that a concurrently running ``run``
already brought past ``T`` (12-6-1-1). Checkpoints are not touched. The pieces share the chunk's
``T``: a resume reads the chunk again with a later one, so a committed piece is rewritten, never
skipped, and each piece keeps the lease row's shared lock only briefly (A7).

Deleting by existence instead of by key range keeps the two databases' key orders out of it:
DSQL sorts text in the C collation, the target in its own. A tombstone is stored, when it is
dead-lettered, as the DSQL delete record of its key (``dsql_rows.delete_record``), which ``admin
dlq replay`` applies under last-writer-wins.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Optional

from ..apply.applier import Applier, ApplyResult
from ..apply.batch import Batch, BufferedRecord, RowChange, build_batch, detach
from ..apply.encoding import EncodePolicy
from ..apply.holds import _payload
from ..errors import ReplicatorError
from ..mapping.fingerprint import table_fingerprint
from ..mapping.model import MappingSet, TableMapping
from ..mapping.pk import canonical_pk, display_pk
from ..meta import hold, snapshot_progress
from ..meta.snapshot_progress import Progress
from ..record.decode import decode_value
from ..runnable import tables_command
from ..source import dsql_rows
from ..target import rows as target_rows
from ..target.catalog import CatalogSnapshot, TableInfo
from ..target.db import TargetDb

SHARD = "snapshot"
TX_ID = "snapshot"
PIECE_ROWS = 1000           # rows per target transaction within a chunk (A7)
_HOLD_ATTEMPTS = 3          # the table's end: a worker may hold one of its holds for a moment


@dataclass
class TableResult:
    table: str
    upserted: int = 0           # rows read from DSQL and applied
    written: int = 0            # rows that won last-writer-wins
    deleted: int = 0            # target rows DSQL no longer has, deleted
    delete_skipped: int = 0     # of those, already changed by run after T (kept)
    dead_letters: int = 0       # rows of the upsert phase, and holds, that could not be written
    chunks: int = 0
    resumed: bool = False
    seconds: float = 0.0
    kept: int = 0               # rows that lost to a newer change of run (both phases): never held or dead letters
    held: int = 0               # rows of the table still held at its end (a UNIQUE value is taken)
    delete_dead_letters: int = 0    # tombstones that could not be applied

    @property
    def complete(self) -> bool:
        """The table equals DSQL as of its read: nothing held, no dead letter (D45)."""
        return not (self.held or self.dead_letters or self.delete_dead_letters)


@dataclass
class SnapshotOptions:
    chunk_rows: int = 5000
    margin_ns: int = 1_000_000_000
    restart: bool = False       # kept for callers; the resync decides with table(resume=...)
    progress: Callable[[TableResult, str], None] = field(default=lambda result, phase: None)
    piece_rows: int = PIECE_ROWS
    sleep: Callable[[float], None] = time.sleep


def new_run_id() -> str:
    """A resync's id: in every progress row it writes and in its record (``meta/resync_run.py``)."""
    return uuid.uuid4().hex[:12]


def progress_fingerprint(info: TableInfo, mapping: TableMapping) -> str:
    """The print a progress row keeps: the mapping's (run publishes the same, D42) and the DSQL key,
    which a COMPOSITE_KEY table's mapping does not hold. A row whose print differs is not resumed:
    its cursor is a key of another order (A11)."""
    return table_fingerprint(mapping) + ":" + ",".join(info.pk)


def choose_tables(dsql_catalog: CatalogSnapshot, mappings: MappingSet,
                  keys: list[str]) -> list[tuple[TableInfo, TableMapping]]:
    """The DSQL tables to reload, checked before anything is written (also before the preview
    ``admin resync`` prints without --yes)."""
    chosen = []
    problems = []
    for key in keys:
        info = dsql_catalog.tables.get(key)
        mapping = mappings.tables.get(key)
        if info is None:
            problems.append(f"{key}: not a DSQL table")
        elif mapping is None or not mapping.replicable:
            state = mapping.classification.value if mapping else "not mapped"
            problems.append(f"{key}: {state}" + (f" ({'; '.join(mapping.reasons)})" if mapping and mapping.reasons
                                                 else ""))
        elif not info.pk:
            problems.append(f"{key}: no primary key")
        else:
            chosen.append((info, mapping))
    if problems:
        raise ReplicatorError("these tables cannot be reloaded", why="\n".join(problems),
                              action="name DSQL tables as schema.table; this lists them",
                              commands=(tables_command(every=True),))
    return chosen


class Snapshotter:
    def __init__(self, *, dsql: TargetDb, reader: TargetDb, applier: Applier, dsql_catalog: CatalogSnapshot,
                 mappings: MappingSet, engine: str, policy: EncodePolicy, progress_db: TargetDb,
                 options: SnapshotOptions = SnapshotOptions()) -> None:
        self.dsql = dsql
        self.reader = reader                # a target connection for key reads (lenient loaders installed)
        self.applier = applier
        self.dsql_catalog = dsql_catalog
        self.mappings = mappings
        self.engine = engine
        self.policy = policy
        self.progress_db = progress_db
        self.options = options

    def tables(self, keys: list[str]) -> list[tuple[TableInfo, TableMapping]]:
        """The DSQL tables to reload, checked before anything is written."""
        return choose_tables(self.dsql_catalog, self.mappings, keys)

    def run(self, keys: list[str]) -> list[TableResult]:
        return [self.table(info, mapping) for info, mapping in self.tables(keys)]

    # ------------------------------------------------------------------ one table

    def table(self, info: TableInfo, mapping: TableMapping, *, run_id: Optional[str] = None,
              by: Optional[str] = None, resume: bool = False) -> TableResult:
        """Reload one table. ``resume``: go on from its unfinished progress row (the caller decided
        that it may, ``snapshot_progress.resume_blockers``); otherwise start it over under
        ``run_id`` (a new one when None)."""
        started = time.monotonic()
        result = TableResult(info.key)
        db = self.progress_db
        state = snapshot_progress.load(db, info.key)
        db.rollback()
        if resume and state is not None and not state.finished and not state.legacy:
            result.resumed = True
            if run_id is not None and state.run_id != run_id:
                # Resumed by a resync of its own: the row is that resync's from now on (status
                # reads a resync's tables by run id).
                state = replace(state, run_id=run_id, by=by or state.by)
                snapshot_progress.advance(db, info.key, phase=state.phase, cursor=state.cursor, meta=state)
                db.commit()
        else:
            snapshot_progress.start(db, info.key, run_id=run_id or new_run_id(), by=by,
                                    fingerprint=progress_fingerprint(info, mapping))
            db.commit()
            state = snapshot_progress.load(db, info.key)
            db.rollback()
        assert state is not None
        cursor = state.cursor
        if state.phase == snapshot_progress.DELETE:
            self._deletes(info, mapping, cursor, result, state)
            cursor = None
        self._upserts(info, mapping, cursor, result, state)
        self.settle_holds(mapping, result)
        snapshot_progress.advance(db, info.key, phase=snapshot_progress.DONE, cursor=None, meta=state)
        db.commit()
        result.seconds = time.monotonic() - started
        return result

    def _apply(self, batch: Batch) -> ApplyResult:
        return self.applier.apply(batch)

    def _upserts(self, info: TableInfo, mapping: TableMapping, cursor: Optional[list[str]], result: TableResult,
                 meta: Progress) -> None:
        limit = self.options.chunk_rows
        while True:
            ts = dsql_rows.now_ns(self.dsql) - self.options.margin_ns     # before the read (D15)
            chunk = dsql_rows.read_chunk(self.dsql, info, cursor, limit)
            last = len(chunk.rows) < limit
            arrival = datetime.now(timezone.utc)
            entries = [BufferedRecord(f"{SHARD}:{info.key}", arrival, dsql_rows.full_record(info, row, ts, TX_ID))
                       for row in chunk.rows]
            next_cursor = chunk.cursor or cursor
            # The last chunk leaves the row in its upsert phase, after the last key: the table is done
            # only once its holds are settled (``table``), so run times none of them out before.
            write = _progress(info.key, snapshot_progress.UPSERT, next_cursor, meta, upserted=len(entries))
            pieces = _pieces(entries, self.options.piece_rows) or [[]]     # an empty chunk still moves the row
            for number, piece in enumerate(pieces):
                batch = detach(build_batch(SHARD, piece, self.mappings, self.policy))
                final = number == len(pieces) - 1
                batch = replace(batch, ledger={}, writes=(write,) if final else ())
                outcome = self._apply(batch)
                result.upserted += len(piece)
                result.written += outcome.winners
                result.kept += outcome.lww_skipped
                result.dead_letters += outcome.dlq
            result.chunks += 1
            self.options.progress(result, "upsert")
            if last:
                return
            cursor = next_cursor

    def _deletes(self, info: TableInfo, mapping: TableMapping, cursor: Optional[Any], result: TableResult,
                 meta: Progress) -> None:
        limit = self.options.chunk_rows
        after = target_rows.unpack(json.dumps(cursor)) if cursor else None
        pk = mapping.pk_columns
        source_names = [c.source_name for c in pk]
        while True:
            keys = target_rows.read_keys(self.reader, mapping, after, limit)
            self.reader.rollback()
            last = len(keys) < limit
            decoded = [target_rows.decoded_key(key, mapping, self.engine) for key in keys]
            ts = dsql_rows.now_ns(self.dsql) - self.options.margin_ns
            present = _present(self.dsql, info, mapping, source_names, decoded)
            gone: list[tuple[str, tuple[Any, ...], bytes]] = []
            for values in decoded:
                key = canonical_pk(values)
                if key in present:
                    continue
                encoded = tuple(target_rows.encode(c, v, self.engine, self.policy) for c, v in zip(pk, values))
                gone.append((key, encoded, _tombstone(info, mapping, source_names, values, key, ts)))
            gone.sort(key=lambda g: g[0])
            if decoded:     # the encoded form binds even for keys Python cannot hold (infinity)
                after = [target_rows.encode(c, v, self.engine, self.policy) for c, v in zip(pk, decoded[-1])]
            phase = snapshot_progress.UPSERT if last else snapshot_progress.DELETE
            packed = json.loads(target_rows.pack(after)) if (after and not last) else None
            write = _progress(info.key, phase, packed, meta, deleted=len(gone))
            arrival = datetime.now(timezone.utc)
            pieces = _pieces(gone, self.options.piece_rows) or [[]]
            for number, piece in enumerate(pieces):
                entries = tuple(BufferedRecord(f"{SHARD}:{info.key}", arrival, raw) for _, _, raw in piece)
                rows = tuple(RowChange(mapping.source_key, mapping.target_key, key, ts, "delete", encoded, (), (),
                                       TX_ID, None, index, "d") for index, (key, encoded, _) in enumerate(piece))
                final = number == len(pieces) - 1
                batch = Batch(shard_id=SHARD, entries=entries, rows=rows, detached=True,
                              writes=(write,) if final else ())
                outcome = self._apply(batch)
                result.deleted += outcome.deletes
                result.delete_skipped += outcome.lww_skipped
                result.kept += outcome.lww_skipped
                result.delete_dead_letters += outcome.dlq
            result.chunks += 1
            self.options.progress(result, "delete")
            if last:
                return

    # ------------------------------------------------------------------ the table's end

    def settle_holds(self, mapping: TableMapping, result: TableResult) -> None:
        """Retry the table's holds once, run's and the resync's own (last-writer-wins makes either
        safe), with no stream position: none can time out here. Those still held start their
        timeout again (``hold.restart_timeout``) and are counted in ``result.held``."""
        db = self.progress_db
        after: Optional[str] = None
        while True:
            found = hold.of_table(db, mapping.target_key, after_pk=after)
            db.rollback()
            if not found:
                break
            for attempt in range(_HOLD_ATTEMPTS):
                try:
                    outcome = self._retry_holds(found)
                    result.dead_letters += outcome.dlq
                    break
                except hold.HoldsBusy:
                    if attempt + 1 < _HOLD_ATTEMPTS:
                        self.options.sleep(1.0)
            after = found[-1].pk
        result.held = hold.count_table(db, mapping.target_key)
        if result.held:
            hold.restart_timeout(db, mapping.target_key)
        db.commit()

    def _retry_holds(self, found: Sequence[hold.HeldRecord]) -> ApplyResult:
        live = [h for h in found if not h.superseded]
        entries = [BufferedRecord(f"hold:{h.id}", h.held_since, _payload(h.raw_json)) for h in live]
        batch = replace(detach(build_batch(SHARD, entries, self.mappings, self.policy)), ledger={})
        return self.applier.retry_holds(batch, live, stream_position=None,
                                        superseded=[h for h in found if h.superseded])


def _pieces(items: Sequence[Any], size: int) -> list[list[Any]]:
    return [list(items[i:i + size]) for i in range(0, len(items), max(1, size))]


def _tombstone(info: TableInfo, mapping: TableMapping, source_names: list[str], values: list[Any], key: str,
               ts: int) -> bytes:
    """The stored form of a tombstone: the DSQL delete record of its key, which ``admin dlq replay``
    builds and applies like a CDC delete (D45). When the key does not read back to the same key
    (a value the CDC form cannot hold), the older description, which is only shown."""
    try:
        image = dsql_rows.key_image(info, source_names, values)
        types = {c.source_name: c.source_type for c in mapping.pk_columns}
        again = canonical_pk([decode_value(types[name], image[name], column=name) for name in source_names])
        if again == key:
            return dsql_rows.delete_record(info, image, ts, TX_ID)
    except Exception:  # noqa: BLE001 - the description below is kept instead
        pass
    return json.dumps({"snapshot_delete": mapping.source_key, "pk": display_pk(key)}).encode("utf-8")


def _progress(table_key: str, phase: str, cursor: Optional[Any], meta: Progress, *, upserted: int = 0,
              deleted: int = 0) -> Callable[[TargetDb], None]:
    def write(db: TargetDb) -> None:
        snapshot_progress.advance(db, table_key, phase=phase, cursor=cursor, meta=meta, upserted=upserted,
                                  deleted=deleted)

    return write


def _present(dsql: TargetDb, info: TableInfo, mapping: TableMapping, source_names: list[str],
             keys: list[list[Any]]) -> set[str]:
    """Canonical keys among ``keys`` that DSQL still has."""
    if not keys:
        return set()
    try:
        found = dsql_rows.read_rows_by_key(dsql, info, source_names, keys, columns=source_names)
    except ReplicatorError:
        raise
    except Exception as exc:  # noqa: BLE001
        dsql.rollback()
        raise dsql_rows.read_error(f"cannot look up {info.key} keys in DSQL", exc) from None
    types = {c.source_name: c.source_type for c in mapping.pk_columns}
    return {canonical_pk([decode_value(types[name], image[name], column=name) for name in source_names])
            for image in found}
