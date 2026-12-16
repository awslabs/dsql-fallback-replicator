# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Apply chunked records once their fragments are complete (requirements 4-3~6; design §3.6).

The worker calls ``run`` right after committing a batch that stored fragments or chunked main
records, so a record completed by its last fragment is applied at once even if nothing else
arrives on Kinesis. The supervisor loop calls ``scan`` at start and every minute (records left
complete by a crash between those two steps) and ``expire`` every ten minutes (timeouts).

Each completed record becomes a detached batch of one synthetic ``full`` record that goes
through the normal path (LWW at that moment, 4-6; ledger counted now, 19-2). The batch's last
piece claims the record's buffer rows first, so when two workers complete the same record the
second gets ``AlreadyConsumed`` and commits nothing.

Outcomes per record:
- complete, CRC32C matches: applied; fragments deleted, chunks marked consumed.
- CRC32C mismatch: main record dead-lettered; fragments kept until the orphan timeout (4-4).
- every chunk already consumed: a duplicate of a processed record; its main rows are dropped.
- still missing fragments after the timeout in stream time: dead-lettered (4-5).
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional

from ..logs import event
from ..mapping.model import MappingSet
from ..meta import fragments, lease
from ..meta.fragments import MainRow
from ..record.envelope import MAX_IMAGE_BYTES, ChangeRecord, EnvelopeError, parse_record
from ..record.reassembly import ReassemblyError, checksum, join, synthesize
from ..target.pool import TargetPool
from .applier import Applier
from .batch import (
    Batch,
    BufferedRecord,
    DlqItem,
    UnknownColumnPolicy,
    build_batch,
    detach,
    rebuild,
    require_known_columns,
)
from .encoding import EncodePolicy

SCAN_SHARD = "reassembly"
_GROUP = 100


@dataclass
class ReassemblyReport:
    applied: int = 0          # reassembled and processed by the normal path
    crc_failed: int = 0
    invalid: int = 0
    duplicates: int = 0
    raced: int = 0            # another worker processed the record first
    waiting: int = 0

    def add(self, other: "ReassemblyReport") -> None:
        for name in ("applied", "crc_failed", "invalid", "duplicates", "raced", "waiting"):
            setattr(self, name, getattr(self, name) + getattr(other, name))


@dataclass
class ExpiryReport:
    warned: list[str] = field(default_factory=list)       # first chunk id of each record
    dead_lettered: list[str] = field(default_factory=list)
    orphan_fragments: int = 0
    markers: int = 0


@dataclass(frozen=True)
class _Pending:
    main: MainRow
    record: ChangeRecord

    @property
    def chunk_ids(self) -> tuple[str, ...]:
        return tuple(sorted(ref.chunk_id for _, ref in self.record.chunk_refs))

    @property
    def key(self) -> str:
        return self.chunk_ids[0]

    def entry(self, data: Optional[bytes] = None) -> BufferedRecord:
        return BufferedRecord(f"chunk:{self.key}", self.main.arrived_at,
                              data if data is not None else self.main.data.encode("utf-8"))


class Reassembler:
    def __init__(self, pool: TargetPool, applier: Applier, mappings: Callable[[], MappingSet], policy: EncodePolicy,
                 *, on_unknown_column: UnknownColumnPolicy = "ignore",
                 refresh_catalog: Optional[Callable[[frozenset[str]], None]] = None,
                 log: Optional[logging.Logger] = None) -> None:
        if applier.owner_id is None:
            # Fail at start, not in the periodic expiry job: its cleanup checks the lease it holds.
            raise ValueError("a Reassembler needs the replicator's Applier, which holds the lease")
        self.pool = pool
        self.applier = applier
        self._owner_id: str = applier.owner_id
        self._mappings = mappings
        self._policy = policy
        self._on_unknown_column = on_unknown_column
        self._refresh = refresh_catalog
        self.log = log or logging.getLogger("dsql_fallback_replicator")

    # ------------------------------------------------------------------ completion

    def run(self, shard_id: str, chunk_ids: Sequence[str]) -> ReassemblyReport:
        """Process every record referencing ``chunk_ids`` that can be processed now."""
        report = ReassemblyReport()
        if not chunk_ids:
            return report
        loaded = self._read(lambda db: self._load(db, chunk_ids))
        if loaded is None:
            return report
        pending, present, consumed = loaded
        for item in pending:
            if set(item.chunk_ids) <= consumed:
                self._process(self._duplicate(shard_id, item), report, "duplicates")
            elif all(present.get(ref.chunk_id, 0) >= ref.total_fragments for _, ref in item.record.chunk_refs):
                self._complete(shard_id, item, report)
            else:
                report.waiting += 1
        return report

    def scan(self) -> ReassemblyReport:
        """Every main record in the buffer: the safety net after a crash or a failed read."""
        report = ReassemblyReport()
        ids = self._read(fragments.main_chunk_ids)
        for start in range(0, len(ids or []), _GROUP):
            report.add(self.run(SCAN_SHARD, (ids or [])[start:start + _GROUP]))
        return report

    def _load(self, db, chunk_ids: Sequence[str]) -> tuple[list[_Pending], dict[str, int], set[str]]:  # type: ignore[no-untyped-def]
        pending: dict[str, _Pending] = {}
        for main in fragments.mains(db, chunk_ids):
            try:
                record = parse_record(main.data)
            except EnvelopeError:
                continue    # stored only after it parsed; cannot happen
            if not isinstance(record, ChangeRecord) or not record.chunk_refs:
                continue
            item = _Pending(main, record)
            pending.setdefault(item.key, item)
        all_ids = sorted({c for item in pending.values() for c in item.chunk_ids})
        present = fragments.present_fragments(db, all_ids)
        consumed = fragments.consumed(db, all_ids)
        return list(pending.values()), present, consumed

    def _complete(self, shard_id: str, item: _Pending, report: ReassemblyReport) -> None:
        refs = item.record.chunk_refs
        sizes = self._read(lambda db: {image: fragments.fragment_bytes(db, ref.chunk_id, ref.total_fragments)
                                       for image, ref in refs})
        if sizes is None:
            return
        large = {image: size for image, size in sizes.items() if size > MAX_IMAGE_BYTES}
        if large:       # not loaded: no DSQL row is that large
            image, size = next(iter(large.items()))
            message = f"{image} image is {size:,} bytes, above {MAX_IMAGE_BYTES:,}: not a DSQL row; not reassembled"
            self._process(self._dead_letter(shard_id, item, "permanent", "image_too_large", message), report, "invalid")
            return
        texts = self._read(lambda db: {image: fragments.fragment_texts(db, ref.chunk_id, ref.total_fragments)
                                       for image, ref in refs})
        if texts is None:
            return
        images: dict[str, str] = {}
        for image, ref in refs:
            if len(texts[image]) < ref.total_fragments:
                report.raced += 1           # released by another worker between the two reads
                return
            images[image] = join(texts[image])
            actual = checksum(images[image])
            if actual != ref.crc32c:
                message = (f"{image} image of chunk {ref.chunk_id}: CRC32C {actual} != {ref.crc32c} over "
                           f"{ref.total_fragments} fragments; fragments kept until the orphan timeout")
                event(self.log, logging.WARNING, "chunked record failed its CRC32C check",
                      table=item.record.source.table_key, chunk=ref.chunk_id, expected=ref.crc32c, actual=actual)
                self._process(self._dead_letter(shard_id, item, "permanent", "crc32c_mismatch", message), report,
                              "crc_failed")
                return
        try:
            data = synthesize(item.main.data, images)
        except ReassemblyError as exc:
            self._process(self._dead_letter(shard_id, item, "permanent", exc.code, str(exc)), report, "invalid")
            return
        batch = build_batch(shard_id, [item.entry(data)], self._mappings(), self._policy,
                            on_unknown_column=self._on_unknown_column)
        batch = detach(batch, claims=item.chunk_ids, release_fragments=item.chunk_ids)
        if self._process(batch, report, "applied"):
            event(self.log, logging.INFO, "chunked record reassembled", table=item.record.source.table_key,
                  chunks=list(item.chunk_ids), bytes=len(data))

    # ------------------------------------------------------------------ timeouts

    def expire(self, position: Optional[datetime], *, warn_after: timedelta, give_up_after: timedelta,
               markers_before: datetime) -> ExpiryReport:
        """Timeouts in stream time (4-5). ``position``: every open shard has been read up to this
        Kinesis arrival time; None while one has not been read at all, which suspends timeouts."""
        report = ExpiryReport()
        if position is not None:
            waiting = self._read(fragments.waiting) or []
            records: dict[str, tuple[_Pending, datetime]] = {}
            for row in waiting:
                try:
                    record = parse_record(row.data)
                except EnvelopeError:
                    continue
                if not isinstance(record, ChangeRecord) or not record.chunk_refs:
                    continue
                item = _Pending(MainRow(row.chunk_id, row.data, row.arrived_at), record)
                known = records.get(item.key)
                records[item.key] = (item, min(row.arrived_at, known[1]) if known else row.arrived_at)
            present = self._read(lambda db: fragments.present_fragments(
                db, sorted({c for item, _ in records.values() for c in item.chunk_ids}))) or {}
            for key, (item, arrived) in sorted(records.items()):
                waited = position - arrived
                have = {ref.chunk_id: f"{present.get(ref.chunk_id, 0)}/{ref.total_fragments}"
                        for _, ref in item.record.chunk_refs}
                if waited >= give_up_after:
                    message = (f"fragments still missing after {waited} of stream time ({have}); "
                               "the main record is kept here, its partial fragments until the orphan timeout")
                    batch = self._dead_letter(SCAN_SHARD, item, "fragment_timeout", "fragments_missing", message)
                    if self._process(batch, ReassemblyReport(), "applied"):
                        report.dead_lettered.append(key)
                        event(self.log, logging.ERROR, "chunked record dead-lettered: fragments missing",
                              table=item.record.source.table_key, chunks=have, waited_seconds=int(waited.total_seconds()))
                elif waited >= warn_after:
                    report.warned.append(key)
                    event(self.log, logging.WARNING, "chunked record still waiting for fragments",
                          table=item.record.source.table_key, chunks=have, waited_seconds=int(waited.total_seconds()))

        def cleanup(db) -> tuple[int, int]:  # type: ignore[no-untyped-def]
            lease.check_for_batch(db, self._owner_id)
            orphans = fragments.drop_orphan_fragments(db, position - give_up_after) if position is not None else 0
            markers = fragments.drop_consumed_markers(db, markers_before)
            db.commit()
            return orphans, markers

        with self.pool.connection() as db:
            report.orphan_fragments, report.markers = cleanup(db)
        if report.orphan_fragments:
            event(self.log, logging.WARNING, "orphan fragments dropped", count=report.orphan_fragments)
        return report

    # ------------------------------------------------------------------ helpers

    def _duplicate(self, shard_id: str, item: _Pending) -> Batch:
        return detach(Batch(shard_id=shard_id, entries=()), claims=item.chunk_ids)

    def _dead_letter(self, shard_id: str, item: _Pending, error_class: str, code: str, message: str) -> Batch:
        mapping = self._mappings().tables.get(item.record.source.table_key)
        letter = DlqItem(0, code, message, error_class=error_class,
                         table_key=mapping.target_key if mapping is not None else None, ts_ns=item.record.ts_ns)
        return detach(Batch(shard_id=shard_id, entries=(item.entry(),), dlq_items=(letter,)), claims=item.chunk_ids)

    def _process(self, batch: Batch, report: ReassemblyReport, outcome: str) -> bool:
        if batch.catalog_refresh and self._refresh is not None:
            self._refresh(batch.catalog_refresh)
            batch = rebuild(batch, self._mappings(), self._policy, self._on_unknown_column)
        require_known_columns(batch, self._on_unknown_column)
        try:
            self.applier.apply(batch)
        except fragments.AlreadyConsumed:
            report.raced += 1
            return False
        setattr(report, outcome, getattr(report, outcome) + 1)
        return True

    def _read(self, fn):  # type: ignore[no-untyped-def]
        """Reads only. A failure leaves the buffer as it is; the next scan tries again."""
        try:
            with self.pool.connection() as db:
                try:
                    return fn(db)
                finally:
                    db.rollback()
        except (lease.LeaseLostError, lease.FrozenError):
            raise
        except Exception as exc:  # noqa: BLE001 - deferred to the periodic scan
            event(self.log, logging.WARNING, "reassembly deferred to the next scan", error=str(exc))
            return None
