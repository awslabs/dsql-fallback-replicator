# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Turn one shard's Kinesis records into one target transaction's work (design §3.2).

Steps, in order:
1. Parse the envelope. Invalid records go to the dead-letter queue with their raw text.
2. Split off fragments and chunked main records (reassembled later, 4-2~6).
3. Collect tx_ledger deltas for every change record that carries ``transaction``, before
   mapping and before reduction: ``total_records`` counts rows of every table.
4. Map the source table. Records of tables that are not replicated are counted and dropped.
5. Extract and serialize the target primary key (5-2-3). Deletes without ``before`` and
   undecodable keys go to the dead-letter queue (4-8).
6. Reduce to one record per (table, pk): the largest (ts_ns, upsert over delete, txId,
   record_id) (5-7; the upsert rule is the watermark's, ``lww.wins``).
7. Decode and encode the remaining records' columns. Failures go to the dead-letter queue.
8. Sort by (table, pk) (5-2-2).

``build_batch`` is a pure function of its inputs. The batch keeps its input records so it
can be rebuilt after a catalog refresh (design §5.3) and so dead-lettered records keep
their original text (8-4).

Steps 5 and 7 run for every column of every record, on the worker threads' single core (the
GIL). Each mapping is compiled once into a plan that holds every column's decoder and encoder,
chosen from its types up front; the values are the same as ``decode_value`` and
``encode_value`` give.
"""

from __future__ import annotations

import base64
import functools
import time
import weakref
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Literal, Optional

from ..errors import ReplicatorError
from ..mapping.model import ColumnMapping, MappingSet, TableMapping
from ..mapping.pk import PkError, canonical_pk
from ..record.decode import DecodeError, DecodeWarning, Warn, decode_value, decoder
from ..record.envelope import ChangeRecord, EnvelopeError, Fragment, parse_record
from ..runnable import dfr
from ..source.dsql_catalog import CANARY_TABLE
from ..source.kinesis import KinesisRecord
from ..source.shard_reader import PollResult
from . import encode_mysql, encode_pg
from .encoding import EncodeError, Encoder, EncodePolicy, passthrough

UnknownColumnPolicy = Literal["ignore", "fail", "dlq"]

# Sequence numbers of records that are not read from Kinesis at that moment: held records
# (``hold:<id>``), reassembled records (``chunk:<chunk_id>``) and rows read from DSQL by
# snapshot and verify (``snapshot:<table>``).
DETACHED_PREFIXES = ("hold:", "chunk:", "snapshot:")


@dataclass(frozen=True)
class BufferedRecord:
    sequence_number: str
    arrival: datetime
    data: bytes
    size: int = field(init=False, repr=False, compare=False)    # len(data)

    def __init__(self, sequence_number: str, arrival: datetime, data: bytes) -> None:
        # Written out to store ``size`` once (read three times per record: twice when a batch is
        # cut, once for its stats) without a __post_init__ call per record. Frozen:
        # object.__setattr__, as the generated __init__ does. A test keeps it equal to the fields.
        set_field = object.__setattr__
        set_field(self, "sequence_number", sequence_number)
        set_field(self, "arrival", arrival)
        set_field(self, "data", data)
        set_field(self, "size", len(data))

    @classmethod
    def of(cls, record: KinesisRecord) -> "BufferedRecord":
        return cls(record.sequence_number, record.arrival, record.data)

    @property
    def kinesis_sequence(self) -> Optional[str]:
        """The Kinesis sequence number, or None for a held or reassembled record."""
        return None if self.sequence_number.startswith(DETACHED_PREFIXES) else self.sequence_number

    def raw_text(self) -> str:
        """The original payload for the dead-letter queue. Non-UTF-8 bytes are kept as Base64."""
        try:
            return self.data.decode("utf-8")
        except UnicodeDecodeError:
            return "base64:" + base64.b64encode(self.data).decode("ascii")


@dataclass(frozen=True)
class RowChange:
    source_key: str
    table_key: str                  # target table
    pk: str                         # canonical key (watermark key)
    ts_ns: int
    op: Literal["upsert", "delete"]
    pk_values: tuple[Any, ...]      # encoded bind values of the target PK, target PK order
    columns: tuple[str, ...]        # upsert: target columns written, mapping order
    values: tuple[Any, ...]         # upsert: encoded bind values for ``columns``
    tx_id: str
    record_id: Optional[str]
    entry: int                      # index into Batch.entries
    source_op: Literal["c", "u", "d"] = "u"


@dataclass(frozen=True)
class FragmentPiece:
    entry: int
    chunk_id: str
    index: int
    data: str


@dataclass(frozen=True)
class ChunkedMain:
    entry: int
    record: ChangeRecord


@dataclass(frozen=True)
class DlqItem:
    entry: int
    error_code: str
    message: str
    error_class: str = "permanent"
    table_key: Optional[str] = None
    pk: Optional[str] = None
    ts_ns: Optional[int] = None


@dataclass
class LedgerDelta:
    total_records: int
    first_arrival: datetime
    record_ids: set[str] = field(default_factory=set)
    table_keys: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class Note:
    table_key: str
    column: Optional[str]
    message: str


@dataclass(frozen=True)
class BatchStats:
    received: int = 0
    bytes: int = 0
    rows: int = 0                   # RowChange entries handed to the applier
    dup_skipped: int = 0            # collapsed by in-batch reduction
    dlq: int = 0
    fragments: int = 0
    chunked: int = 0
    canary: int = 0
    ledger_untracked: int = 0       # change records without the transaction object (4-9)
    unmapped: Mapping[str, int] = field(default_factory=dict)   # tables unknown to the mapping
    skipped: Mapping[str, int] = field(default_factory=dict)    # excluded / infeasible / unmapped-new tables

    @property
    def balanced(self) -> bool:
        """Every received record is accounted for exactly once (invariant 19-9)."""
        return self.received == (self.rows + self.dup_skipped + self.dlq + self.fragments + self.chunked
                                 + self.canary + sum(self.unmapped.values()) + sum(self.skipped.values()))


@dataclass(frozen=True)
class Batch:
    shard_id: str
    entries: tuple[BufferedRecord, ...]
    rows: tuple[RowChange, ...] = ()
    fragments: tuple[FragmentPiece, ...] = ()
    chunked: tuple[ChunkedMain, ...] = ()
    canary: tuple[ChangeRecord, ...] = ()
    ledger: Mapping[str, LedgerDelta] = field(default_factory=dict)
    dlq_items: tuple[DlqItem, ...] = ()
    stats: BatchStats = field(default_factory=BatchStats)
    last_sequence: Optional[str] = None       # checkpoint to commit; None leaves it unchanged
    last_ts_ns: Optional[int] = None
    last_arrival_at: Optional[datetime] = None
    caught_up_at: Optional[datetime] = None
    closes_shard: bool = False
    catalog_refresh: frozenset[str] = frozenset()             # source tables to re-read (design §5.3)
    unknown_columns: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    missing_columns: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    notes: tuple[Note, ...] = ()
    reduced: tuple[RowChange, ...] = ()       # records that lost in-batch reduction (run --dry-run counts them)
    # A detached batch holds records already past the checkpoint (holds, reassembled records)
    # and never moves one.
    detached: bool = False
    # Reassembled or abandoned chunked records (design §3.6): the batch deletes the main rows of
    # these chunks and fails if another worker already did, so a record is processed once.
    claims: tuple[str, ...] = ()
    release_fragments: tuple[str, ...] = ()   # chunks whose fragments are deleted and marked consumed
    # Extra state written by the last piece, in the same transaction (snapshot progress, 12-6-2).
    writes: tuple[Callable[[Any], None], ...] = ()


def detach(batch: Batch, *, claims: Sequence[str] = (), release_fragments: Sequence[str] = ()) -> Batch:
    return replace(batch, last_sequence=None, last_ts_ns=None, last_arrival_at=None, caught_up_at=None,
                   closes_shard=False, detached=True, claims=tuple(sorted(claims)),
                   release_fragments=tuple(sorted(release_fragments)))


def rebuild(batch: Batch, mappings: MappingSet, policy: EncodePolicy, on_unknown_column: UnknownColumnPolicy) -> Batch:
    """The same records with the current mapping, after a catalog refresh (design §5.3)."""
    fresh = build_batch(batch.shard_id, batch.entries, mappings, policy, caught_up_at=batch.caught_up_at,
                        closes_shard=batch.closes_shard, on_unknown_column=on_unknown_column)
    if batch.detached:
        fresh = detach(fresh, claims=batch.claims, release_fragments=batch.release_fragments)
        if not batch.ledger:
            fresh = replace(fresh, ledger={})
    return fresh


def require_known_columns(batch: Batch, on_unknown_column: str) -> None:
    """``mapping.on_unknown_column: fail`` (6-10)."""
    if batch.unknown_columns and on_unknown_column == "fail":
        raise ReplicatorError(
            "CDC records carry columns that the mapping does not know",
            why="; ".join(f"{t}: {', '.join(c)}" for t, c in batch.unknown_columns.items()),
            action="add the columns to the target, then refresh the mapping (or set mapping.on_unknown_column "
                   "to ignore)",
            commands=(dfr("admin", "mapping", "refresh"),),
        )


# --------------------------------------------------------------------------- building


Convert = Callable[[Any, Optional[Warn]], Any]
_ABSENT = object()                  # a column the record does not carry


def _pk_decoder(column: ColumnMapping) -> Callable[[Any], Any]:
    """``decode_value`` for one primary key column, with the decoder looked up once."""
    name, type_name = column.source_name, column.source_type
    decode = decoder(type_name)
    if decode is None:
        return lambda raw: decode_value(type_name, raw, column=name)     # raises UnsupportedType
    return lambda raw: None if raw is None else decode(raw, name, None)


def _converter(column: ColumnMapping, encode: Encoder) -> Convert:
    """``encode(decode_value(...))`` for one column: its JSON value to its bind value."""
    name, type_name = column.source_name, column.source_type
    decode = decoder(type_name)
    if decode is None:
        return lambda raw, warn: encode(decode_value(type_name, raw, column=name, warn=warn))   # raises
    if encode is passthrough:
        return lambda raw, warn: None if raw is None else decode(raw, name, warn)
    return lambda raw, warn: encode(None if raw is None else decode(raw, name, warn))


class _TablePlan:
    """A table mapping's per-column choices (decoder, encoder, bounds) made once, not per value.

    A mapping is never changed, only replaced by a catalog refresh (6-6): a plan holds for as long
    as its mapping object lives. It keeps no reference to that object.
    """

    def __init__(self, mapping: TableMapping, mysql: bool, policy: EncodePolicy) -> None:
        encoder = encode_mysql.encoder if mysql else encode_pg.encoder
        pk = mapping.pk_columns
        self.pk_decoders = tuple((c.source_name, _pk_decoder(c)) for c in pk)
        self.pk_encoders = tuple(encoder(c, policy) for c in pk)
        position = {c.name: i for i, c in enumerate(pk)}
        # Every written column in mapping order: (PK position, None, None) for a key column, whose
        # value is already encoded, and (None, source column, converter) for the others.
        columns: list[tuple[Optional[int], Optional[str], Optional[Convert]]] = []
        for c in mapping.columns:
            if c.name in position:
                columns.append((position[c.name], None, None))
            else:
                columns.append((None, c.source_name, _converter(c, encoder(c, policy))))
        self.columns = tuple(columns)
        self.names = tuple(c.name for c in mapping.columns)
        self.known = frozenset(mapping.source_column_types)


_PlanKey = tuple[int, bool, EncodePolicy]
_PLANS: dict[_PlanKey, tuple["weakref.ref[TableMapping]", _TablePlan]] = {}


def _plan(mapping: TableMapping, mysql: bool, policy: EncodePolicy) -> _TablePlan:
    """The mapping's plan, compiled once for all the batches that use this mapping object.

    Keyed by identity. An entry goes when its mapping does (catalog refreshes replace mappings),
    and the weak reference also tells a live mapping from a newer one at a reused id. Workers
    share the cache: a race only compiles a plan twice.
    """
    key = (id(mapping), mysql, policy)
    hit = _PLANS.get(key)
    if hit is not None and hit[0]() is mapping:
        return hit[1]
    plan = _TablePlan(mapping, mysql, policy)
    _PLANS[key] = (weakref.ref(mapping, functools.partial(_forget_plan, key)), plan)
    return plan


def _forget_plan(key: _PlanKey, ref: "weakref.ref[TableMapping]") -> None:
    hit = _PLANS.get(key)
    if hit is not None and hit[0] is ref:   # not a newer mapping's entry at the same id
        _PLANS.pop(key, None)


TablePlan = _TablePlan


def table_plan(mapping: TableMapping, mysql: bool, policy: EncodePolicy) -> TablePlan:
    """The plan ``build_batch`` uses for ``mapping`` (the same cached object).

    For verify, which turns DSQL rows into what replication writes without the CDC JSON text
    in between: ``pk_decoders`` and ``pk_encoders`` for the key, ``columns`` (a key column's
    PK position, or its source column and converter) and ``names`` for the written columns, in
    mapping order. A converter is called as ``convert(raw, warn)`` with ``warn`` None or a ``Warn``.
    """
    return _plan(mapping, mysql, policy)


@dataclass
class _Candidate:
    record: ChangeRecord
    mapping: TableMapping
    plan: _TablePlan
    source_key: str
    entry: int
    pk: str
    pk_values: tuple[Any, ...]      # decoded (DSQL-side) PK values

    @property
    def order(self) -> tuple[int, int, str, str]:
        """Same as the watermark rule (``lww.wins``): at equal ``ts_ns`` an upsert beats a delete."""
        record_id = self.record.transaction.record_id if self.record.transaction else ""
        return self.record.ts_ns, 0 if self.record.op == "d" else 1, self.record.source.tx_id, record_id


def build_batch(shard_id: str, entries: Sequence[BufferedRecord], mappings: MappingSet, policy: EncodePolicy, *,
                caught_up_at: Optional[datetime] = None, closes_shard: bool = False,
                on_unknown_column: UnknownColumnPolicy = "ignore") -> Batch:
    mysql = mappings.engine == "aurora-mysql"
    replicable: dict[str, TableMapping] = {}
    plans: dict[str, _TablePlan] = {}
    dlq: list[DlqItem] = []
    fragments: list[FragmentPiece] = []
    chunked: list[ChunkedMain] = []
    canary: list[ChangeRecord] = []
    ledger: dict[str, LedgerDelta] = {}
    unmapped: Counter[str] = Counter()
    skipped: Counter[str] = Counter()
    refresh: set[str] = set()
    unknown: dict[str, set[str]] = {}
    missing: dict[str, set[str]] = {}
    notes: dict[tuple[str, Optional[str]], Note] = {}
    untracked = 0
    max_ts: Optional[int] = None
    candidates: dict[tuple[str, str], _Candidate] = {}
    losers: list[_Candidate] = []
    dup_skipped = 0

    for index, entry in enumerate(entries):
        try:
            record = parse_record(entry.data)
        except EnvelopeError as exc:
            dlq.append(DlqItem(index, exc.code, str(exc)))
            continue
        if isinstance(record, Fragment):
            fragments.append(FragmentPiece(index, record.chunk_id, record.index, record.data))
            continue
        source = record.source
        source_key = source.table_key
        if max_ts is None or source.ts_ns > max_ts:
            max_ts = source.ts_ns
        if record.type == "chunked":
            # Counted in the ledger when reassembled (19-2), applied with that moment's LWW (4-6).
            chunked.append(ChunkedMain(index, record))
            continue
        transaction = record.transaction
        if transaction is not None:
            delta = ledger.get(source.tx_id)
            if delta is None:
                delta = ledger[source.tx_id] = LedgerDelta(transaction.total_records, entry.arrival)
            elif entry.arrival < delta.first_arrival:
                delta.first_arrival = entry.arrival
            delta.record_ids.add(transaction.record_id)
            delta.table_keys.add(source_key)
        else:
            untracked += 1
        if source.table == CANARY_TABLE:
            canary.append(record)
            continue
        mapping = replicable.get(source_key)    # seen earlier in this batch
        if mapping is None:
            mapping = mappings.tables.get(source_key)
            if mapping is None:
                unmapped[source_key] += 1
                refresh.add(source_key)      # a table the DSQL catalog cache does not know (17-11-4)
                continue
            if not mapping.replicable:
                skipped[source_key] += 1
                continue
            replicable[source_key] = mapping

        image = record.before if record.op == "d" else record.after
        if image is None:
            # A delete on a table without a primary key: the row cannot be identified (4-8).
            dlq.append(DlqItem(index, "delete_without_key", "delete record has no before image (table without a "
                               "primary key)", table_key=mapping.target_key, ts_ns=record.ts_ns))
            continue
        plan = plans.get(source_key)
        if plan is None:
            plan = plans[source_key] = _plan(mapping, mysql, policy)
        candidate = _key(record, image, mapping, plan, source_key, index, dlq)
        if candidate is None:
            continue
        slot = (mapping.target_key, candidate.pk)
        current = candidates.get(slot)
        if current is None:
            candidates[slot] = candidate
        else:
            dup_skipped += 1
            if candidate.order > current.order:
                candidates[slot] = candidate
                losers.append(current)
            else:
                losers.append(candidate)

    rows: list[RowChange] = []
    warns: dict[str, Warn] = {}
    for candidate in candidates.values():
        warn = warns.get(candidate.source_key)
        if warn is None:
            warn = warns[candidate.source_key] = _warner(candidate.source_key, notes)
        row = _row(candidate, on_unknown_column, dlq, refresh, unknown, missing, warn)
        if row is not None:
            rows.append(row)
    rows.sort(key=lambda r: (r.table_key, r.pk))

    stats = BatchStats(
        received=len(entries),
        bytes=sum(e.size for e in entries),
        rows=len(rows),
        dup_skipped=dup_skipped,
        dlq=len(dlq),
        fragments=len(fragments),
        chunked=len(chunked),
        canary=len(canary),
        ledger_untracked=untracked,
        unmapped=dict(unmapped),
        skipped=dict(skipped),
    )
    assert stats.balanced, stats
    return Batch(
        shard_id=shard_id,
        entries=tuple(entries),
        rows=tuple(rows),
        fragments=tuple(fragments),
        chunked=tuple(chunked),
        canary=tuple(canary),
        ledger=ledger,
        dlq_items=tuple(sorted(dlq, key=lambda d: d.entry)),
        stats=stats,
        last_sequence=entries[-1].sequence_number if entries else None,
        last_ts_ns=max_ts,
        last_arrival_at=entries[-1].arrival if entries else None,
        caught_up_at=caught_up_at,
        closes_shard=closes_shard,
        catalog_refresh=frozenset(refresh),
        unknown_columns={k: tuple(sorted(v)) for k, v in unknown.items()},
        missing_columns={k: tuple(sorted(v)) for k, v in missing.items()},
        notes=tuple(notes.values()),
        reduced=tuple(_loser_row(c) for c in losers),
    )


def _loser_row(candidate: _Candidate) -> RowChange:
    record = candidate.record
    return RowChange(candidate.source_key, candidate.mapping.target_key, candidate.pk, record.ts_ns,
                     "delete" if record.op == "d" else "upsert", (), (), (), record.source.tx_id,
                     record.transaction.record_id if record.transaction else None, candidate.entry, record.op)


def _key(record: ChangeRecord, image: Mapping[str, Any], mapping: TableMapping, plan: _TablePlan, source_key: str,
         index: int, dlq: list[DlqItem]) -> Optional[_Candidate]:
    values: list[Any] = []
    try:
        for name, decode in plan.pk_decoders:
            if name not in image:
                raise DecodeError(f"primary key column {name} is missing from the record", name)
            values.append(decode(image[name]))
        pk = canonical_pk(values)
    except (DecodeError, PkError) as exc:
        code = exc.code if isinstance(exc, DecodeError) else "pk_invalid"
        dlq.append(DlqItem(index, code, str(exc), table_key=mapping.target_key, ts_ns=record.ts_ns))
        return None
    return _Candidate(record, mapping, plan, source_key, index, pk, tuple(values))


def _warner(source_key: str, notes: dict[tuple[str, Optional[str]], Note]) -> Warn:
    """Decoder warnings of one table, kept once per column."""
    def warn(warning: DecodeWarning) -> None:
        notes.setdefault((source_key, warning.column), Note(source_key, warning.column, warning.message))

    return warn


def _fail(dlq: list[DlqItem], candidate: _Candidate, code: str, message: str) -> None:
    dlq.append(DlqItem(candidate.entry, code, message, table_key=candidate.mapping.target_key, pk=candidate.pk,
                       ts_ns=candidate.record.ts_ns))


def _row(candidate: _Candidate, on_unknown_column: UnknownColumnPolicy, dlq: list[DlqItem], refresh: set[str],
         unknown: dict[str, set[str]], missing: dict[str, set[str]], warn: Warn) -> Optional[RowChange]:
    record, mapping, plan = candidate.record, candidate.mapping, candidate.plan
    source_key = candidate.source_key
    record_id = record.transaction.record_id if record.transaction else None

    try:
        pk_values = tuple([encode(value) for encode, value in zip(plan.pk_encoders, candidate.pk_values)])
    except EncodeError as exc:
        _fail(dlq, candidate, exc.code, str(exc))
        return None

    if record.op == "d":
        return RowChange(source_key, mapping.target_key, candidate.pk, record.ts_ns, "delete", pk_values, (), (),
                         record.source.tx_id, record_id, candidate.entry, "d")

    after = record.after or {}
    if not after.keys() <= plan.known:
        extra = [name for name in after if name not in plan.known]
        unknown.setdefault(source_key, set()).update(extra)
        refresh.add(source_key)
        if on_unknown_column == "dlq":
            _fail(dlq, candidate, "unknown_column",
                  f"record has columns not in the DSQL catalog: {', '.join(sorted(extra))}")
            return None

    # Columns in mapping order so rows with the same column set share one statement.
    values: list[Any] = []
    complete = True
    try:
        for pk_index, source_name, convert in plan.columns:
            if convert is None:
                values.append(pk_values[pk_index])  # type: ignore[index]
            elif source_name in after:
                values.append(convert(after[source_name], warn))
            else:
                # Dropped in DSQL, or a record from before the column existed: keep the target
                # value (6-9) and re-read the catalog to confirm.
                missing.setdefault(source_key, set()).add(source_name)  # type: ignore[arg-type]
                refresh.add(source_key)
                values.append(_ABSENT)
                complete = False
    except (DecodeError, EncodeError) as exc:
        _fail(dlq, candidate, exc.code, str(exc))
        return None
    columns = plan.names
    if not complete:
        kept = [(name, value) for name, value in zip(columns, values) if value is not _ABSENT]
        columns, values = tuple(name for name, _ in kept), [value for _, value in kept]
    return RowChange(source_key, mapping.target_key, candidate.pk, record.ts_ns, "upsert", pk_values, columns,
                     tuple(values), record.source.tx_id, record_id, candidate.entry, record.op)


# --------------------------------------------------------------------------- accumulation


@dataclass
class _Pending:
    record: BufferedRecord
    buffered_at: float
    tip: Optional[datetime] = None    # every record that arrived before this time is at or before this one


class BatchBuilder:
    """Accumulates one shard's records and cuts batches at 500 rows / 16 MiB / 1 second (9-3)."""

    def __init__(self, shard_id: str, mappings: Callable[[], MappingSet], policy: EncodePolicy, *,
                 max_rows: int = 500, max_bytes: int = 16 * 1024 * 1024, max_wait_seconds: float = 1.0,
                 on_unknown_column: UnknownColumnPolicy = "ignore",
                 monotonic: Callable[[], float] = time.monotonic) -> None:
        self.shard_id = shard_id
        self._mappings = mappings
        self._policy = policy
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        self.max_wait = max_wait_seconds
        self.on_unknown_column = on_unknown_column
        self._monotonic = monotonic
        self._buffer: list[_Pending] = []
        self._bytes = 0
        self._closed = False
        self._close_emitted = False
        self._idle_tip: Optional[datetime] = None

    @property
    def pending(self) -> int:
        return len(self._buffer)

    @property
    def pending_bytes(self) -> int:
        return self._bytes

    def take_idle_caught_up(self) -> Optional[datetime]:
        """The latest tip time seen while nothing was buffered, then forget it.

        The worker records it as ``caught_up_at`` in a small lease-guarded transaction
        (design §3.12). Valid only because batches of one shard commit in order.
        """
        tip, self._idle_tip = self._idle_tip, None
        return tip

    def add(self, poll: PollResult) -> None:
        now = self._monotonic()
        for record in poll.records:
            buffered = BufferedRecord.of(record)
            self._buffer.append(_Pending(buffered, now))
            self._bytes += buffered.size        # what take() subtracts: data bytes, not the partition key
        if poll.at_tip:
            assert poll.requested_at is not None
            if self._buffer:
                last = self._buffer[-1]
                last.tip = poll.requested_at if last.tip is None else max(last.tip, poll.requested_at)
            else:
                self._idle_tip = poll.requested_at if self._idle_tip is None else max(self._idle_tip,
                                                                                       poll.requested_at)
        if poll.shard_closed:
            self._closed = True

    def ready(self) -> bool:
        if not self._buffer:
            return self._closed and not self._close_emitted
        return (len(self._buffer) >= self.max_rows or self._bytes >= self.max_bytes or self._closed
                or self._monotonic() - self._buffer[0].buffered_at >= self.max_wait)

    def take(self) -> Optional[Batch]:
        if not self._buffer:
            if self._closed and not self._close_emitted:
                self._close_emitted = True
                return Batch(shard_id=self.shard_id, entries=(), closes_shard=True)
            return None
        count = size = 0
        for pending in self._buffer:
            if count and (count >= self.max_rows or size + pending.record.size > self.max_bytes):
                break
            count += 1
            size += pending.record.size   # a single oversized record forms its own batch (9-3-1)
        chosen, self._buffer = self._buffer[:count], self._buffer[count:]
        self._bytes -= size
        tips = [p.tip for p in chosen if p.tip is not None]
        closes = self._closed and not self._buffer
        if closes:
            self._close_emitted = True
        return build_batch(self.shard_id, [p.record for p in chosen], self._mappings(), self._policy,
                           caught_up_at=max(tips) if tips else None, closes_shard=closes,
                           on_unknown_column=self.on_unknown_column)

    def rebuild(self, batch: Batch) -> Batch:
        """The same records with the current mapping, after a catalog refresh (design §5.3)."""
        return rebuild(batch, self._mappings(), self._policy, self.on_unknown_column)

