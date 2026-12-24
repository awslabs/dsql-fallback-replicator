# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Compare DSQL and the target (requirements 12-9, 13-1~7, 19-11~13; design §8).

A table is checked in two passes, both in chunks:

- forward: read DSQL rows in DSQL key order, turn them into what replication would write
  (decoder, mapping, encoders, 13-4), read the same keys from the target and compare each
  column by its canonical form (``target/rows.py``). Finds missing and different rows.
- reverse: read target keys in target key order and ask DSQL which exist. Finds extra rows.

Rows change while they are compared. A difference is not counted when the target's watermark
for that key moved at or after the DSQL read time ``T`` (minus a margin): the row was changed
after the read and is checked again in the next round. ``T`` is read before the read, so it is
a lower bound of the read's snapshot. With ``as_of_replicated`` a chunk with differences also
waits until the replicator has passed a DSQL time ``U`` read after the read (the target's canary
was written after ``U``), so every change the read saw has been applied when the target is read
again (13-3). ``U``, not ``T``: a change committed between ``T`` and the read is in the read, and
waiting only for ``T`` re-reads the target before it arrives (a false "missing").
Without the canary this is not possible and the report says so.

The canary proves less than that, though: each canary record goes to one shard (random
partition keys), and the target keeps the newest. The wait ends as soon as the fastest shard
that carried a canary written after ``U`` has applied it, while another shard, or DSQL itself
(it retries throttled records after later ones went through), can still be behind. So
continuous verification does not record a difference at once (``ContinuousVerifier._recheck``):
the pass keeps the keys with their watermarks, and once every shard has applied what arrived
up to ``RECHECK_DELAY_SECONDS`` after the last of them was found, it reads the watermarks
again; the round compares other tables meanwhile. Only keys replication has not touched since
are differences. For that the kept watermark must be no newer than the row it was compared
with: continuous verification reads the target in REPEATABLE READ, so the rows and the
watermarks of one compare come from one snapshot (two READ COMMITTED statements could see a
batch commit in between).

The hashes of the design are not needed: rows are compared column by column in Python, which
also names the columns that differ.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from operator import itemgetter
from typing import Any, NamedTuple, Optional, Protocol

from .. import eta
from ..apply.batch import BufferedRecord, build_batch, table_plan
from ..apply.encoding import EncodeError, EncodePolicy
from ..errors import ReplicatorError
from ..logs import event
from ..mapping.model import MappingSet, TableMapping
from ..mapping.pk import PkError, canonical_pk, display_pk
from ..meta import checkpoint, hold, init_record, resync_run, trust, verify_log
from ..meta.trust import TableTrust
from ..record.decode import DecodeError, decode_value
from ..source import dsql_rows
from ..source.dsql_catalog import CANARY_TABLE
from ..target import rows as target_rows
from ..target import server as target_server
from ..target.catalog import CatalogSnapshot, TableInfo
from ..target.db import TargetDb, statement_chunks, value_size
from . import canary, watchdog

SHARD = "snapshot"          # verify reuses the snapshot record form (never applied)
MAX_SAMPLES = 10
NO_EXTRA = "skipped (--skip-extra-rows)"


@dataclass
class TableReport:
    table: str
    target: str
    dsql_rows: Optional[int] = None
    target_rows: Optional[int] = None
    chunks: int = 0
    rows_checked: int = 0
    keys_checked: int = 0
    missing: int = 0
    different: int = 0
    extra: int = 0
    changed: int = 0                # changed after the read; checked again next round
    unverifiable: int = 0           # DSQL rows replication would dead-letter
    # Of the DSQL rows compared, those the replicator has written (a watermark: run or a snapshot
    # wrote the key since the first init), and of the differences, those on such keys. A
    # difference on a key the replicator never wrote is data that already differed at the cut
    # over, or a change that never reached the replicator: not one it applied wrongly.
    written_checked: int = 0
    written_differ: int = 0
    samples: list[str] = field(default_factory=list)
    columns: dict[str, int] = field(default_factory=dict)       # differing column -> rows
    ranges: list[list[Optional[str]]] = field(default_factory=list)   # DSQL key ranges of differing chunks
    not_compared: list[str] = field(default_factory=list)
    reverse_skipped: Optional[str] = None       # why the extra-row search stopped (a key that does not map back)
    extra_searched: bool = False                # every target key was looked up in DSQL
    as_of_ts_ns: Optional[int] = None
    waited: bool = False
    lag_unknown: bool = False
    complete: bool = False
    # Continuous verification only (``TableVerifier.apply_recheck``): the differences looked at
    # again; of them, those replication has since given a change it lacked (lag), those it has
    # changed again since the read and those with a newer change held (both: not known); and
    # the differences not kept for the re-check.
    rechecked: int = 0
    cleared: int = 0
    changed_again: int = 0
    held: int = 0
    not_rechecked: int = 0

    @property
    def differences(self) -> int:
        return self.missing + self.different + self.extra

    @property
    def ok(self) -> bool:
        """No difference, and every check asked for was done. ``--skip-extra-rows`` does not ask for the
        extra-row search, so such a pass is ok without being a whole-table match."""
        return self.complete and self.differences == 0 and self.reverse_skipped is None

    @property
    def whole_table_match(self) -> bool:
        """What ``verify_log`` records as a match (last-known-good): no difference, and both
        passes covered the whole table. A pass that did not look for target rows DSQL lacks
        proves nothing about them, and cutback's orphan rule (D87) relies on that."""
        return self.complete and self.differences == 0 and self.extra_searched and self.as_of_ts_ns is not None

    @property
    def extra_not_searched(self) -> Optional[str]:
        """Why target rows DSQL lacks were not looked for, for the text; None when they were. The
        JSON's ``extra_rows_not_checked`` stays ``reverse_skipped`` (null for ``--skip-extra-rows``)."""
        if self.extra_searched:
            return None
        return self.reverse_skipped or NO_EXTRA

    def sample(self, key: str, what: str) -> None:
        if len(self.samples) < MAX_SAMPLES:
            self.samples.append(f"{display_pk(key)} ({what})")

    def detail(self) -> dict[str, Any]:
        # differences_on_written_rows: whether replication wrote any of the rows that differ, so
        # that status can say what verify said of a mismatch (the 2026-12-18 redesign, G08).
        return {"missing": self.missing, "different": self.different, "extra": self.extra,
                "columns": self.columns, "samples": self.samples, "ranges": self.ranges[:MAX_SAMPLES],
                verify_log.WRITTEN_DIFFERENCES: self.written_differ, **self.recheck_counts()}

    def recheck_counts(self) -> dict[str, int]:
        """The re-check's counts, only after one: ``verify`` and ``rollback --verify`` print
        what they did."""
        if not self.rechecked:
            return {}
        return {"rechecked": self.rechecked, "cleared": self.cleared, "changed_again": self.changed_again,
                "held": self.held, "not_rechecked": self.not_rechecked}

    def as_json(self) -> dict[str, Any]:
        return {"table": self.table, "target": self.target, "ok": self.ok, "dsql_rows": self.dsql_rows,
                "target_rows": self.target_rows, "chunks": self.chunks, "rows_checked": self.rows_checked,
                "keys_checked": self.keys_checked, "missing": self.missing, "different": self.different,
                "extra": self.extra, "changed_after_read": self.changed, "unverifiable": self.unverifiable,
                "rows_written_by_replicator": self.written_checked,
                "differences_on_written_rows": self.written_differ,
                "differing_columns": self.columns, "samples": self.samples, "ranges": self.ranges,
                "not_compared_columns": self.not_compared, "extra_rows_not_checked": self.reverse_skipped,
                "extra_rows_checked": self.extra_searched, "last_known_good_recorded": self.whole_table_match,
                "as_of_ts_ns": self.as_of_ts_ns, "waited_for_replication": self.waited,
                "replication_position_unknown": self.lag_unknown, "complete": self.complete,
                **self.recheck_counts()}


Wait = Callable[[int], bool]        # wait until the replicator passed this DSQL time; False: unknown
Mark = tuple[int, bool]             # a key's watermark: ts_ns, deleted


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Suspect(NamedTuple):
    """A difference a pass counted, kept so that continuous verification can look at it again."""

    kind: str                       # "missing", "different" or "extra"
    pk: str                         # canonical key (the watermark key)
    mark: Optional[Mark]            # the key's watermark at the compare that counted it
    read_ns: int                    # the DSQL time read just before the DSQL read that counted it
    columns: tuple[str, ...]        # the differing columns ("different")
    range_index: Optional[int]      # index into ``report.ranges``; None for "extra"


class TableVerifier:
    """One pass over one table. With ``keep_suspects`` (continuous verification) it keeps up to that
    many of the differences it counts, each with its key's watermark, for ``apply_recheck``. With
    0 it keeps none: what ``verify`` and ``rollback --verify`` report."""

    def __init__(self, *, dsql: TargetDb, target: TargetDb, info: TableInfo, mapping: TableMapping,
                 mappings: MappingSet, engine: str, policy: EncodePolicy, margin_ns: int = 1_000_000_000,
                 wait: Optional[Wait] = None, pace: Callable[[], None] = lambda: None, keep_suspects: int = 0,
                 now: Callable[[], datetime] = _utc_now,
                 on_chunk: Optional[Callable[[TableReport], None]] = None,
                 between: Callable[[], None] = lambda: None) -> None:
        self.dsql = dsql
        self.target = target
        self.info = info
        self.mapping = mapping
        self.mappings = mappings
        self.engine = engine
        self.policy = policy
        self.margin_ns = margin_ns         # cutback's orphan check counts from it (integrity.VERIFY_MARGIN_NS)
        self.wait = wait
        self.pace = pace
        self.columns = [c for c in mapping.columns if target_rows.compared(c)]
        self.report = TableReport(info.key, mapping.target_key,
                                  not_compared=[c.name for c in mapping.columns if not target_rows.compared(c)])
        self._key_of = target_rows.key_canonicalizer(mapping.pk_columns)
        self._decode_key = target_rows.key_decoder(mapping, engine)
        self._comparer = target_rows.Comparer(self.columns)
        self._position_cache: dict[tuple[str, ...], Optional[tuple[int, ...]]] = {}
        self.keep_suspects = keep_suspects
        self._now = now
        self.suspects: list[Suspect] = []
        self.last_found_at: Optional[datetime] = None     # when the pass last counted a difference
        # Called after each chunk the forward pass compared (``report.rows_checked`` grown): the
        # progress verify prints in a terminal, and the verifier's ``current`` in the status.
        self.on_chunk = on_chunk
        # Called between two chunks of the pass, forward or reverse, when none of its transactions
        # is open (every read ends with a rollback): continuous verification re-checks the other
        # tables whose re-check is due there (``ContinuousVerifier._between_chunks``).
        self.between = between

    # ------------------------------------------------------------------ whole table

    def run(self, chunk_rows: int, *, counts: bool = False, reverse: bool = True) -> TableReport:
        if counts:
            self.report.dsql_rows = dsql_rows.count_rows(self.dsql, self.info)
            self.report.target_rows = target_rows.count(self.target, self.mapping)
            self.target.rollback()
        cursor: Optional[list[str]] = None
        while True:
            cursor, more = self.forward(cursor, chunk_rows)
            if not more:
                break
            self.between()
        if reverse:
            after: Optional[list[Any]] = None
            while True:
                self.between()          # the first: after the last forward chunk
                after, more = self.backward(after, chunk_rows)
                if not more:
                    break
            self.report.extra_searched = self.report.reverse_skipped is None
        self.report.complete = True
        return self.report

    def _read_time(self) -> int:
        self.pace()
        return dsql_rows.now_ns(self.dsql)

    def _waited(self) -> None:
        """Wait until the replicator passed a DSQL time taken now, after the read: every change
        the read saw was committed before it."""
        if self.wait is None:
            return
        if self.wait(dsql_rows.now_ns(self.dsql)):
            self.report.waited = True
        else:
            self.report.lag_unknown = True

    # ------------------------------------------------------------------ forward

    def forward(self, cursor: Optional[list[str]], limit: int) -> tuple[Optional[list[str]], bool]:
        ts = self._read_time()
        self.pace()
        chunk = dsql_rows.read_chunk(self.dsql, self.info, cursor, limit)
        report = self.report
        report.chunks += 1
        report.as_of_ts_ns = ts if report.as_of_ts_ns is None else min(report.as_of_ts_ns, ts)
        if not chunk.rows:
            return cursor, False
        rows, failed = expected_rows(chunk.rows, self.info, self.mappings, self.policy)
        report.unverifiable += failed
        report.rows_checked += len(rows)
        suspects = self._compare(rows, ts, tally=True)
        if suspects and self.wait is not None:
            # Only rows that differ wait: a lagging replicator cannot make a row look equal.
            self._waited()
            suspects = self._compare([r for r, _, _ in suspects], ts)
        before = report.differences
        slot = len(report.ranges)       # where this chunk's range goes if it counts a difference
        for row, outcome, mark in suspects:
            if outcome == "changed":
                report.changed += 1
            elif outcome == "missing":
                report.missing += 1
                report.written_differ += mark is not None
                report.sample(row.pk, "missing")
                self._keep(Suspect("missing", row.pk, mark, ts, (), slot))
            else:
                report.different += 1
                report.written_differ += mark is not None
                report.sample(row.pk, "different: " + ", ".join(outcome))
                for name in outcome:
                    report.columns[name] = report.columns.get(name, 0) + 1
                self._keep(Suspect("different", row.pk, mark, ts, tuple(outcome), slot))
        if report.differences > before:
            report.ranges.append([cursor[0] if cursor else None, chunk.cursor[0] if chunk.cursor else None])
        if self.on_chunk is not None:
            self.on_chunk(report)
        return chunk.cursor, len(chunk.rows) >= limit

    def _compare(self, rows: list[Any], ts: int, *, tally: bool = False) -> list[tuple[Any, Any, Optional[Mark]]]:
        """Rows that do not match: ``"missing"``, ``"changed"`` (after the read) or the differing
        columns, each with its key's watermark as this compare read it. ``tally``: the first
        compare of a chunk counts the rows the replicator has written (``written_checked``)."""
        if not rows:
            return []
        found = target_rows.read_by_key(self.target, self.mapping, [r.pk_values for r in rows], self.columns)
        marks = _watermarks(self.target, self.mapping.target_key, [r.pk for r in rows])
        self.target.rollback()
        if tally:
            self.report.written_checked += sum(1 for r in rows if r.pk in marks)
        threshold = ts - self.margin_ns
        key_of, differing = self._key_of, self._comparer.differing
        out: list[tuple[Any, Any, Optional[Mark]]] = []
        for row in rows:
            got = found.get(key_of(row.pk_values))
            mark = marks.get(row.pk)
            recent = mark is not None and mark[0] >= threshold
            if got is None:
                out.append((row, "changed" if recent else "missing", mark))
                continue
            positions = self._positions(row.columns)
            if positions is not None:
                values = row.values
                differ = differing([values[i] for i in positions], got)
            else:   # a column the row does not write (dropped in DSQL) is not compared
                written = dict(zip(row.columns, row.values))
                pairs = [(written[c.name], value, c) for c, value in zip(self.columns, got) if c.name in written]
                differ = target_rows.differing_columns([p[0] for p in pairs], [p[1] for p in pairs],
                                                       [p[2] for p in pairs])
            if differ:
                out.append((row, "changed" if recent else differ, mark))
        return out

    def _positions(self, columns: tuple[str, ...]) -> Optional[tuple[int, ...]]:
        """Where the compared columns are in a row that writes ``columns``; None when the row
        does not write all of them. Rows of a table share one column tuple: computed once."""
        try:
            return self._position_cache[columns]
        except KeyError:
            pass
        index = {name: i for i, name in enumerate(columns)}
        positions = tuple(index[c.name] for c in self.columns) if all(c.name in index for c in self.columns) \
            else None
        self._position_cache[columns] = positions
        return positions

    # ------------------------------------------------------------------ reverse

    def backward(self, after: Optional[list[Any]], limit: int) -> tuple[Optional[list[Any]], bool]:
        keys = target_rows.read_keys(self.target, self.mapping, after, limit)
        self.target.rollback()
        if not keys:
            return after, False
        try:
            decoded = [self._decode_key(k) for k in keys]
        except target_rows.KeyRoundTripError as exc:
            self.report.reverse_skipped = exc.what
            return after, False
        ts = self._read_time()
        self.pace()
        names = [c.source_name for c in self.mapping.pk_columns]
        types = {c.source_name: c.source_type for c in self.mapping.pk_columns}
        images = dsql_rows.read_rows_by_key(self.dsql, self.info, names, decoded, columns=names)
        present = {canonical_pk([decode_value(types[n], image[n], column=n) for n in names]) for image in images}
        self.report.keys_checked += len(keys)
        pk = self.mapping.pk_columns
        encoded = [tuple(target_rows.encode(c, v, self.engine, self.policy) for c, v in zip(pk, d)) for d in decoded]
        absent = [(k, d) for k, d in zip(encoded, decoded) if canonical_pk(d) not in present]
        if absent:
            self._waited()
            # Still on the target after the replicator passed T, and not changed since?
            still = target_rows.read_by_key(self.target, self.mapping, [k for k, _ in absent], [])
            marks = _watermarks(self.target, self.mapping.target_key, [canonical_pk(d) for _, d in absent])
            self.target.rollback()
            for key, values in absent:
                canon = canonical_pk(values)
                if self._key_of(key) not in still:
                    self.report.changed += 1
                    continue
                mark = marks.get(canon)
                if mark is not None and mark[0] >= ts - self.margin_ns:
                    self.report.changed += 1
                    continue
                self.report.extra += 1
                self.report.written_differ += mark is not None
                self.report.sample(canon, "extra")
                self._keep(Suspect("extra", canon, mark, ts, (), None))
        return list(encoded[-1]), len(keys) >= limit

    # ------------------------------------------------------------------ re-check (continuous)

    def _keep(self, suspect: Suspect) -> None:
        self.last_found_at = self._now()
        if len(self.suspects) < self.keep_suspects:
            self.suspects.append(suspect)

    def apply_recheck(self, marks: Mapping[str, Mark], held: Collection[str] = ()) -> bool:
        """Count only the kept differences replication has not touched since the pass counted
        them. ``marks`` are the kept keys' watermarks read again once replication has passed
        them, ``held`` the kept keys with a newer change held back by a UNIQUE conflict.

        - The watermark has not moved: the difference stays. A watermark that is gone counts as
          not moved: replication only ever writes newer ones; only watermark GC deletes them, and
          only old ones, which a key that differs can well have.
        - It moved to a change committed before the read (``read_ns``): the target lacked a
          change the read had seen, so the difference was lag (``cleared``).
        - It moved to a change committed after the read: replication has rewritten the row
          since, so whether it also differed for another reason is not known (``changed_again``;
          a conversion error on a row that changes all the time). A key with a newer change held
          is not known either (``held``): the change is on its way, or it never comes.

        False: inconclusive. Nothing remains, and some differences are not known or were not
        kept, so this pass can neither record a match nor a mismatch."""
        report = self.report
        kept = self.suspects
        overflow = report.differences - len(kept)
        confirmed: list[Suspect] = []
        cleared = changed_again = waiting = 0
        for s in kept:
            mark = marks.get(s.pk)
            if s.pk in held:
                waiting += 1
            elif mark is None or mark == s.mark:
                confirmed.append(s)
            elif mark[0] <= s.read_ns:
                cleared += 1
            else:
                changed_again += 1
        report.missing = sum(1 for s in confirmed if s.kind == "missing")
        report.different = sum(1 for s in confirmed if s.kind == "different")
        report.extra = sum(1 for s in confirmed if s.kind == "extra")
        report.written_differ = sum(1 for s in confirmed if s.mark is not None)
        report.samples, report.columns = [], {}
        for s in confirmed:
            report.sample(s.pk, "different: " + ", ".join(s.columns) if s.kind == "different" else s.kind)
            for name in s.columns:
                report.columns[name] = report.columns.get(name, 0) + 1
        slots = sorted({s.range_index for s in confirmed if s.range_index is not None})
        report.ranges = [report.ranges[i] for i in slots]
        report.rechecked, report.cleared, report.not_rechecked = len(kept), cleared, overflow
        report.changed_again, report.held = changed_again, waiting
        return bool(confirmed) or not (overflow or changed_again or waiting)


def _live_holds(db: TargetDb, table_key: str, keys: list[str]) -> set[str]:
    """The keys of ``keys`` with a held record that is still a hold (not superseded): a newer
    change replication has not applied, so the key's watermark has not moved for it either."""
    d = db.dialect
    found: set[str] = set()
    for chunk in statement_chunks(keys, 1, d, max_rows=target_rows.KEYS_PER_STATEMENT, row_size=value_size):
        rows = db.fetchall(f"SELECT h.pk FROM {d.meta('hold')} h WHERE h.table_key = %s "
                           f"AND h.pk IN ({', '.join(['%s'] * len(chunk))}) AND NOT {hold.superseded(d)}",
                           [table_key, *chunk])
        found.update(str(r[0]) for r in rows)
    return found


def _one_snapshot_per_transaction(db: TargetDb) -> None:
    """Every later transaction of ``db`` reads one snapshot (REPEATABLE READ). A compare reads the
    rows, then their watermarks: under READ COMMITTED (PostgreSQL's default, and MySQL's when
    the cluster is set so) a batch committed between the two statements pairs an old row with
    its new watermark, and the re-check would find that watermark unchanged and record lag.
    The verifier's transactions are short (each compare ends with a rollback); its only write,
    ``record``, is one upsert of the table's ``verify_log`` row."""
    db.execute("SET SESSION transaction_isolation = 'REPEATABLE-READ'" if db.dialect.is_mysql
               else "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    db.commit()          # PostgreSQL: a SET in a transaction that rolls back is undone


def _watermarks(db: TargetDb, table_key: str, keys: list[str]) -> dict[str, tuple[int, bool]]:
    found: dict[str, tuple[int, bool]] = {}
    for chunk in statement_chunks(keys, 1, db.dialect, max_rows=target_rows.KEYS_PER_STATEMENT,
                                  row_size=value_size):
        rows = db.fetchall(f"SELECT pk, ts_ns, deleted FROM {db.dialect.meta('watermark')} WHERE table_key = %s "
                           f"AND pk IN ({', '.join(['%s'] * len(chunk))})", [table_key, *chunk])
        found.update({r[0]: (int(r[1]), bool(r[2])) for r in rows})
    return found


class ExpectedRow(NamedTuple):
    """One DSQL row as replication writes it: the fields of the upsert ``build_batch`` makes."""

    pk: str                         # canonical key (watermark key)
    pk_values: tuple[Any, ...]      # encoded bind values of the target PK, target PK order
    columns: tuple[str, ...]        # target columns written, mapping order
    values: tuple[Any, ...]         # encoded bind values for ``columns``


def expected_rows(images: Sequence[dict[str, Any]], info: TableInfo, mappings: MappingSet,
                  policy: EncodePolicy) -> tuple[list[ExpectedRow], int]:
    """What ``build_batch`` makes of ``full_record`` images of one DSQL read (13-4): the upserts
    in its order, and how many rows it dead-letters (replication would not write them).

    The images go through the mapping's plan, the decoders and encoders replication uses, as they
    are. Writing each one as CDC JSON text and parsing it again took a quarter of verify's CPU and
    gives back the same values: an image holds None, str, int, bool, empty lists and Decimals made
    from ``repr(float)``, which always has a fraction or an exponent, so JSON reads them back as
    the same Decimals (tests/unit/test_verify_equivalence.py runs both).
    Every other step is ``build_batch``'s, in its order: key errors, a later row with an equal
    canonical key (equal ``ts_ns``, op and txId: the first wins and the later one is dropped),
    then key encoding and the columns; a column missing from the image is not written.
    """
    if info.name == CANARY_TABLE:
        return [], 0                # build_batch keeps canary records apart: no rows
    mapping = mappings.tables.get(info.key)
    if mapping is None or not mapping.replicable:
        return [], 0                # counted as unmapped or skipped: no rows, no dead letters
    plan = table_plan(mapping, mappings.engine == "aurora-mysql", policy)
    pk_decoders, pk_encoders, columns, names = plan.pk_decoders, plan.pk_encoders, plan.columns, plan.names
    needed = frozenset(name for _, name, convert in columns if convert is not None)
    rows: list[ExpectedRow] = []
    seen: set[str] = set()
    failed = 0
    for image in images:
        try:
            keys = []
            for name, decode in pk_decoders:
                if name not in image:
                    raise DecodeError(f"primary key column {name} is missing from the record", name)
                keys.append(decode(image[name]))
            pk = canonical_pk(keys)
        except (DecodeError, PkError):
            failed += 1
            continue
        if pk in seen:
            continue                # lost the in-batch reduction: neither checked nor a dead letter
        seen.add(pk)
        try:
            pk_values = tuple([encode(value) for encode, value in zip(pk_encoders, keys)])
        except EncodeError:
            failed += 1
            continue
        complete = image.keys() >= needed
        try:
            if complete:            # every row of a read: no per-column presence check
                values = [pk_values[pk_index] if convert is None  # type: ignore[index]
                          else convert(image[source_name], None)  # type: ignore[index]
                          for pk_index, source_name, convert in columns]
            else:
                values = [pk_values[pk_index] if convert is None  # type: ignore[index]
                          else convert(image[source_name], None) if source_name in image else _ABSENT
                          for pk_index, source_name, convert in columns]
        except (DecodeError, EncodeError):
            failed += 1
            continue
        if complete:
            rows.append(ExpectedRow(pk, pk_values, names, tuple(values)))
        else:
            kept = [(name, value) for name, value in zip(names, values) if value is not _ABSENT]
            rows.append(ExpectedRow(pk, pk_values, tuple(n for n, _ in kept), tuple(v for _, v in kept)))
    rows.sort(key=_BY_KEY)
    return rows, failed


_ABSENT = object()
_BY_KEY = itemgetter(0)             # build_batch sorts by (table, pk); one table here


def wait_for_canary(open_target: Callable[[], TargetDb], *, timeout: float = 60.0, poll: float = 1.0,
                    sleep: Callable[[float], None] = time.sleep) -> Wait:
    """``as_of_replicated``: wait until a canary written after ``ts`` reached the target."""

    def wait(ts_ns: int) -> bool:
        moment = datetime.fromtimestamp(ts_ns / 1e9, timezone.utc)
        deadline = time.monotonic() + timeout
        db = open_target()
        try:
            while True:
                applied = canary.read(db)
                db.rollback()
                if applied is not None and applied.written_at >= moment:
                    return True
                if time.monotonic() >= deadline:
                    return False
                watchdog.note_wait("waiting for replication to pass the verify read")
                sleep(poll)
        finally:
            db.close()

    return wait


# --------------------------------------------------------------------------- one row (13-7)


@dataclass
class RowReport:
    table: str
    key: str
    in_dsql: bool
    in_target: bool
    differing: list[str]
    watermark: Optional[tuple[int, bool]]
    held: bool
    dead_letters: int
    values: list[tuple[str, Any, Any]]          # column, expected (encoded from DSQL), target


def check_row(*, dsql: TargetDb, target: TargetDb, info: TableInfo, mapping: TableMapping, mappings: MappingSet,
              engine: str, policy: EncodePolicy, key_texts: list[str]) -> RowReport:
    by_name = {c.name: c for c in info.columns}
    pk = mapping.pk_columns
    if len(key_texts) != len(pk):
        from ..cli.output import count     # no "(s)" (STYLE rule 3, X15)

        raise ReplicatorError(f"{mapping.target_key} has {count(len(pk), 'primary key column')} "
                              f"({', '.join(c.name for c in pk)}); give one --pk per column")
    typed = dsql_rows.typed_values(dsql, TableInfo(info.schema, info.name,
                                                   tuple(by_name[c.source_name] for c in pk),
                                                   tuple(c.source_name for c in pk)), key_texts)
    decoded = [decode_value(c.source_type, typed[c.source_name], column=c.source_name) for c in pk]
    key = canonical_pk(decoded)
    images = dsql_rows.read_rows_by_key(dsql, info, [c.source_name for c in pk], [decoded])
    encoded_key = tuple(target_rows.encode(c, v, engine, policy) for c, v in zip(pk, decoded))
    columns = [c for c in mapping.columns if target_rows.compared(c)]
    found = target_rows.read_by_key(target, mapping, [encoded_key], columns)
    got = found.get(target_rows.canonical_key(encoded_key, pk))
    d = target.dialect
    marks = _watermarks(target, mapping.target_key, [key])
    held = target.fetchone(f"SELECT 1 FROM {d.meta('hold')} h WHERE table_key = %s AND pk = %s "
                           f"AND NOT {hold.superseded(d)}", (mapping.target_key, key)) is not None
    dead = target.fetchone(f"SELECT count(*) FROM {d.meta('dlq')} WHERE table_key = %s AND pk = %s "
                           "AND status = 'pending'", (mapping.target_key, key))
    target.rollback()
    expected: dict[str, Any] = {}
    if images:
        entry = BufferedRecord(f"{SHARD}:{info.key}", datetime.now(timezone.utc),
                               dsql_rows.full_record(info, images[0], 0, "verify"))
        batch = build_batch(SHARD, [entry], mappings, policy)
        if batch.rows:
            expected = dict(zip(batch.rows[0].columns, batch.rows[0].values))
    values = [(c.name, expected.get(c.name), got[i] if got is not None else None) for i, c in enumerate(columns)]
    differing = [] if not images or got is None else target_rows.differing_columns(
        [v[1] for v in values if v[0] in expected], [v[2] for v in values if v[0] in expected],
        [c for c in columns if c.name in expected])
    return RowReport(mapping.target_key, key, bool(images), got is not None, differing, marks.get(key), held,
                     int(dead[0]) if dead else 0, values)


# --------------------------------------------------------------------------- continuous (19-11~13)


@dataclass(frozen=True)
class VerifySettings:
    interval_seconds: int
    chunk_rows: int
    source_rps: float


class ContinuousVerifier(threading.Thread):
    """Re-verify every replicated table once per ``interval_seconds`` while ``run`` runs.

    A thread of its own: a chunk with differences waits for the replicator to pass the chunk's
    read time, and the supervisor thread, which writes the canary, must not wait for itself. Rounds
    are skipped while replication is behind (19-11, 9-9); the first round therefore starts right
    after the initial catch-up (12-9). DSQL being unreachable pauses verification without failing
    ``run``. The watchdog does not watch this thread: a stuck verification must not restart the
    replicator, and the DSQL connection's TCP timeouts bound every wait.

    A round keeps the tables it has not compared yet (D70), and those set aside for their
    re-check (below). When replication falls behind, the round pauses between tables and goes on
    with the next table as soon as replication is current again; after an error it goes on with
    the table that failed, ``RETRY_SECONDS`` later. A set-aside table whose mapping changed during
    the pause is compared again. Only a round that compared every table schedules the next one,
    ``interval_seconds`` after it ended.

    A table whose comparison keeps failing while DSQL and the target answer (``SELECT 1`` after the
    error) is skipped in this round after ``MAX_TABLE_ATTEMPTS`` and listed in ``failing_tables``
    until it is verified again (D72); the round goes on with the next table. When a connection
    does not answer, the error is not the table's: the round waits and retries, as before. A
    failure while re-checking (or recording) compares the tables again, like one in their pass;
    it counts against a table only when that table was re-checked on its own. Tables that failed
    together are re-checked one at a time after that, so that only the one that fails is listed.

    A table whose target keys do not map back to DSQL keys cannot be searched for extra rows:
    its passes record no match (D91). It is listed in ``extra_rows_not_checked`` with the reason
    until a pass searches it in full, so ``status`` and ``rollback`` can say why it is never verified.
    The list is kept in memory only (no schema change): after a restart it fills again as the
    round reaches each table.

    A pass that finds differences records them only after a re-check (``_recheck``): the canary
    wait of each chunk proves that one shard passed the read, not all of them. The re-check
    waits until ``RECHECK_DELAY_SECONDS`` after the pass last found a difference, and until the
    checkpoint shows that every shard has applied what arrived in Kinesis up to then (at most
    ``RECHECK_TIMEOUT_SECONDS`` more), then reads the kept keys' watermarks again. The delay
    covers changes DSQL published late (throttled records it retried); the checkpoint, committed
    with the data, covers shards that are behind. A table whose shards do not get there, or
    whose differences the re-check can neither clear nor confirm (``apply_recheck``), is not
    recorded and is verified again in the next round; from the second such round in a row the
    log says so as a warning. ``verify`` and ``rollback --verify`` do not re-check: they
    run when DSQL takes no writes and replication is current.

    The table is set aside while the round compares the next ones: in the retest of 2026-12-23,
    6 tables that differed took 31 minutes, one wait after another. Between two tables, and
    between two chunks of a table while replication is current (the decision of 2026-12-24: a
    long pass does not hold back the record of a difference that is due), every set-aside table
    whose delay is over is re-checked, together in one snapshot (``_recheck_due``). Once no
    table is left to compare, or the set-aside tables keep ``MAX_WAITING_SUSPECTS``
    differences, the round waits once for the last of them. They are kept in memory only:
    after a restart they are compared again.

    Reloads and checkpoint resets (``meta/trust.py``) decide the order (H25, H26, D44):

    - a round compares first the tables that are not ``verified``: never matched, or not since
      their last reload or the last checkpoint reset; the verified ones follow;
    - a table a resync is reloading waits: it moves to the end of the round and is compared once
      the reload is done; while every table left is reloading, the round waits
      ``RELOAD_WAIT_SECONDS`` at a time;
    - a re-check that leaves only rows replication wrote since the pass read them (a resync
      rewrote the table under the pass), or that clears every difference while the match it
      records is older than the table's last reload or reset, compares the table again at once,
      once per round. Otherwise such a table stayed unverified until the next round, an hour later.

    ``state()["current"]`` (``trust.VERIFY_CURRENT``) is the table being compared, with the rows
    compared so far and an estimate of its rows, updated per chunk. ``state()["rechecking"]`` is
    the re-check in progress: the table due last, when, its kept keys, and how many tables wait
    with it (``tables``: an older status reads the rest as before, one table's).

    ``state()["round_eta_seconds"]`` (other6 of the 2026-12-09 CLI benchmark, D22; ``eta``) is how
    long the round has left: the rows left (each table's estimate, the current one's less the rows
    compared) at the rate of this round's passes, the time inside them only (``_active``: never a
    pause for lag, a reload or a re-check, not even one between two chunks). A set-aside table
    has no rows left. Absent until the round has compared ``eta.ROWS`` rows in
    ``eta.ACTIVE_SECONDS``, and while a table left has no estimate: its last pass, the newest
    resync's count, else the target's own estimate (read once a round; the first round has no
    other).
    """

    RETRY_SECONDS = 60.0
    MAX_TABLE_ATTEMPTS = 3
    IDLE_SECONDS = 5.0      # how often a waiting verifier looks again (tests shorten it)
    RECHECK_DELAY_SECONDS = 300.0       # covers DSQL publishing a change late (seen up to 224 s)
    RECHECK_TIMEOUT_SECONDS = 300.0     # how long after that every shard may take to get there
    RECHECK_POLL_SECONDS = 5.0
    # The target connection is used at least this often while the re-check waits: it must outlast
    # the wait (a server's idle timeout, a NAT's), and record() and the next table use it after.
    RECHECK_PING_SECONDS = 60.0
    MAX_SUSPECTS = 10_000               # differences kept per table for the re-check
    # Differences kept by the set-aside tables together (about 35 MB, 345 bytes a key): at it the
    # round re-checks them before its next pass. Ten tables that each keep MAX_SUSPECTS (a column
    # the migration left out makes every row differ) still wait for one delay together.
    MAX_WAITING_SUSPECTS = 100_000
    RELOAD_WAIT_SECONDS = 30.0          # how often a round whose tables are all reloading looks again

    def __init__(self, *, settings: VerifySettings, open_dsql: Callable[[], TargetDb],
                 open_target: Callable[[], TargetDb], catalogs: Callable[[], Any], engine: str, policy: EncodePolicy,
                 lagging: Callable[[], bool], stop: threading.Event, log: logging.Logger, canary_enabled: bool = True,
                 clock: Callable[[], float] = time.monotonic, now: Callable[[], datetime] = _utc_now,
                 trust_states: Optional[TrustReader] = None) -> None:
        super().__init__(name="dfr-verify", daemon=True)
        self.settings = settings
        self._open_dsql = open_dsql
        self._open_target = open_target
        self._catalogs = catalogs
        self.engine = engine
        self.policy = policy
        self._lagging = lagging
        self._canary = canary_enabled
        self._stop_event = stop
        self.log = log
        self._clock = clock
        self._now = now             # wall clock: the re-check compares it with checkpoint times
        self._lock = threading.Lock()
        self.round_started_at: Optional[datetime] = None
        self.first_round_started_at: Optional[datetime] = None
        self.last_round_completed_at: Optional[datetime] = None
        self.current_table: Optional[str] = None
        self.last_error: Optional[str] = None
        self._next_round = 0.0
        self._last_call = 0.0
        self._pending: Optional[list[str]] = None     # tables of the round in progress not compared yet
        self._deferred: list[_Deferred] = []          # compared tables whose differences wait for the re-check
        self._alone: set[str] = set()                 # tables re-checked on their own in this round (D72)
        self._round_tables = 0
        self._round_mismatching = 0
        self._attempts: dict[str, int] = {}           # failed comparisons per table in this round
        self._failing: dict[str, str] = {}            # table -> error, until the table is verified again
        self._unsearched: dict[str, str] = {}         # table -> why its extra rows cannot be searched
        self._inconclusive: dict[str, int] = {}       # table -> rounds in a row that recorded nothing for it
        # The re-check in progress: the table due last, recheck_at, keys, and how many tables.
        self.rechecking: Optional[dict[str, Any]] = None
        # The tables' trust states (meta/trust.py): read from the target unless given (tests).
        self._trust_states = trust_states
        self._trust_error: Optional[str] = None       # the last error reading them, logged once
        self._again: set[str] = set()                 # tables compared again at once in this round (H26)
        self._current: Optional[dict[str, Any]] = None    # trust.VERIFY_CURRENT: table, rows, estimate
        self._rows_seen: dict[str, int] = {}          # table -> rows its last whole pass compared
        self._estimates: dict[str, int] = {}          # table -> DSQL rows the newest resync counted
        self._server_estimates: dict[str, int] = {}   # table -> the target's estimate, read once a round
        # The round's work (other6, D22): seconds inside the passes, and the rows they compared.
        self._active = 0.0
        self._round_rows = 0
        self._pass_started: Optional[float] = None    # the clock when the current pass began
        self._pass_key: Optional[str] = None
        self._held_at: Optional[float] = None         # the clock when it stopped for a re-check between chunks

    def state(self) -> dict[str, Any]:
        with self._lock:
            return {"round_started_at": _iso(self.round_started_at),
                    "first_round_started_at": _iso(self.first_round_started_at),
                    "last_round_completed_at": _iso(self.last_round_completed_at),
                    "current_table": self.current_table, "error": self.last_error,
                    "round_tables_left": self._left_count() if self._pending is not None else None,
                    "failing_tables": dict(sorted(self._failing.items())[:20]),
                    # Named up to 20 like failing_tables; rollback needs the count to know it saw them all.
                    "extra_rows_not_checked": dict(sorted(self._unsearched.items())[:20]),
                    "extra_rows_not_checked_count": len(self._unsearched),
                    # A table with differences waits minutes for its re-check: status says so.
                    "rechecking": dict(self.rechecking) if self.rechecking is not None else None,
                    # The table being compared, its rows so far and about how many it has (H25).
                    trust.VERIFY_CURRENT: dict(self._current) if self._current is not None else None,
                    # How long the round has left, once it can tell (other6): absent, never null.
                    **({"round_eta_seconds": left} if (left := self._round_eta()) is not None else {})}

    def _round_eta(self) -> Optional[int]:
        """The round's time left (the class docstring), under ``_lock``; None while it cannot tell."""
        if not self._pending:
            return None
        passing = self._pass_started is not None
        current = int((self._current or {}).get("rows") or 0) if passing else 0
        active = self._active + self._in_pass()
        rows_left = 0
        for key in self._pending:
            estimate = self._estimate(key)
            if estimate is None:
                return None
            rows_left += max(estimate - current, 0) if passing and key == self._pass_key else estimate
        return eta.seconds_left(self._round_rows + current, active, rows_left)

    def _in_pass(self) -> float:
        """The seconds the current pass has run, a re-check between its chunks left out (under
        ``_lock``); 0 between passes."""
        if self._pass_started is None:
            return 0.0
        end = self._held_at if self._held_at is not None else self._clock()
        return max(end - self._pass_started, 0.0)

    def _left_count(self) -> int:
        """The round's tables without a result yet: those to compare and those set aside for their
        re-check. Lock-free (two lengths): ``state()`` calls it under ``_lock``."""
        return len(self._pending or ()) + len(self._deferred)

    def _pace(self) -> None:
        gap = 1.0 / self.settings.source_rps
        wait = self._last_call + gap - self._clock()
        if wait > 0:
            watchdog.note_wait("verify rate limit")
            self._stop_event.wait(wait)
        self._last_call = self._clock()

    def run(self) -> None:
        while not self._stop_event.is_set():
            if self._clock() < self._next_round or self._lagging():
                self._stop_event.wait(self.IDLE_SECONDS)
                continue
            try:
                if self._round():
                    self._next_round = self._clock() + self.settings.interval_seconds
            except _Stopping:
                return
            except Exception as exc:  # noqa: BLE001 - verification never stops run
                message = getattr(exc, "what", None) or str(exc) or type(exc).__name__
                if message != self.last_error:
                    event(self.log, logging.WARNING, "continuous verification paused", error=message[:500],
                          retry_seconds=int(self.RETRY_SECONDS))
                with self._lock:
                    self.last_error = message[:500]
                self._next_round = self._clock() + self.RETRY_SECONDS

    def _round(self) -> bool:
        """A new round, or the rest of a paused one. True when every table has been compared, and
        every one set aside re-checked."""
        state = self._catalogs()
        dsql_catalog: CatalogSnapshot = state.dsql
        mappings: MappingSet = state.mappings
        tables = {k: (dsql_catalog.tables[k], m) for k, m in sorted(mappings.tables.items())
                  if m.replicable and k in dsql_catalog.tables and dsql_catalog.tables[k].pk}
        fresh = self._pending is None
        if fresh:
            now = datetime.now(timezone.utc)
            with self._lock:
                self._pending = list(tables)
                self._deferred = []
                self.round_started_at = now
                self.first_round_started_at = self.first_round_started_at or now
                self._failing = {k: v for k, v in self._failing.items() if k in tables}
                self._unsearched = {k: v for k, v in self._unsearched.items() if k in tables}
            self._inconclusive = {k: v for k, v in self._inconclusive.items() if k in tables}
            self._round_tables, self._round_mismatching, self._attempts = len(tables), 0, {}
            self._again, self._alone = set(), set()
            with self._lock:
                self._active, self._round_rows = 0.0, 0
            event(self.log, logging.INFO, "verification round started", tables=len(tables))
        else:
            with self._lock:   # a table no longer replicated since the pause is not compared
                self._pending = [k for k in self._pending if k in tables]
                # A set-aside table whose mapping changed meanwhile is compared again: its pass
                # compared what the old mapping writes.
                kept = [d for d in self._deferred if d.key in tables]
                self._deferred = [d for d in kept if d.verifier.mapping == tables[d.key][1]]
                self._pending[0:0] = [d.key for d in kept if d.verifier.mapping != tables[d.key][1]]
            event(self.log, logging.INFO, "verification round resumed", tables_left=self._left_count(),
                  tables=self._round_tables)
        dsql = self._open_dsql()
        target = self._open_target()
        try:
            dsql_rows.install_loaders(dsql)
            target_rows.install_loaders(target)
            _one_snapshot_per_transaction(target)       # what the re-check compares must be one instant
            wait = wait_for_canary(self._open_target, timeout=120.0, sleep=self._sleep) if self._canary else None
            if fresh:
                self._order_by_trust(target)
                self._server_estimates = _target_estimates(target, tables)
            waiting: set[str] = set()                   # found reloading since the last table compared
            while self._pending or self._deferred:
                if self._stop_event.is_set():
                    raise _Stopping()
                if self._lagging():
                    event(self.log, logging.INFO, "verification round paused: replication is behind",
                          tables_left=self._left_count(), tables=self._round_tables)
                    return False
                if self._recheck_ready(dsql, target):
                    continue
                key = self._pending[0]
                if self._reloading(target, key):
                    # A resync is replacing its rows: compared once the reload is done (H26).
                    waiting.add(key)
                    with self._lock:
                        self._pending.append(self._pending.pop(0))
                    if waiting.issuperset(self._pending):
                        event(self.log, logging.INFO, "verification round waits for a resync to finish its tables",
                              tables_left=self._left_count(), reloading=sorted(waiting)[:MAX_SAMPLES])
                        self._next_round = self._clock() + self.RELOAD_WAIT_SECONDS
                        return False
                    continue
                waiting.clear()
                info, mapping = tables[key]
                with self._lock:
                    self.current_table = info.key
                    self._current = {"table": info.key, "rows": 0, "estimate": self._estimate(key)}
                try:
                    verifier = TableVerifier(dsql=dsql, target=target, info=info, mapping=mapping, mappings=mappings,
                                             engine=self.engine, policy=self.policy, wait=wait, pace=self._pace,
                                             keep_suspects=self.MAX_SUSPECTS, now=self._now, on_chunk=self._progress,
                                             between=lambda: self._between_chunks(dsql, target))
                    with self._lock:
                        self._pass_started, self._pass_key = self._clock(), key
                    try:
                        report = verifier.run(self.settings.chunk_rows)
                    finally:
                        self._passed()
                except (_Stopping, _OtherTables):
                    raise              # _OtherTables: another table's re-check, between this one's chunks
                except Exception as exc:
                    if not self._skip_failing(key, exc, dsql, target):
                        raise          # retried RETRY_SECONDS later, from this table
                    continue
                with self._lock:
                    self._pending.remove(key)       # not always the first: a failed re-check goes before it
                    self._current = None
                    self.current_table = None
                if report.complete:
                    self._rows_seen[key] = report.rows_checked
                found = report.differences
                if found and not report.lag_unknown:
                    # Set aside: re-checked at a later table or chunk boundary once its delay is over,
                    # or when the round has no table left to compare (_recheck_ready).
                    keys = len(verifier.suspects)
                    due = self._due(verifier)
                    event(self.log, logging.INFO, "verification re-checks differences", table=report.table,
                          missing=report.missing, different=report.different, extra=report.extra, keys=keys,
                          not_rechecked=found - keys, recheck_at=due.isoformat())
                    with self._lock:
                        self._deferred.append(_Deferred(key, verifier, found, due))
                    continue
                self._conclude(key, report, found, None, target)
        finally:
            dsql.close()
            target.close()
            with self._lock:
                self.current_table = None
                self._current = None
        with self._lock:
            self._pending = None
            self.last_round_completed_at = datetime.now(timezone.utc)
            self.last_error = None
        event(self.log, logging.INFO, "verification round completed", tables=self._round_tables,
              mismatching=self._round_mismatching)
        return True

    # ------------------------------------------------------------------ reloads and resets (D44)

    def _read_trust(self, target: TargetDb, keys: Sequence[str]) -> Optional[Mapping[str, TableTrust]]:
        """The tables' trust states, or None when they could not be read: the round then goes on
        in key order and compares every table, as before reloads were known."""
        try:
            if self._trust_states is not None:
                found = self._trust_states(target, keys)
            else:
                resync = resync_run.state(target, now=self._now())
                found = trust.table_states(target, keys, reset_at=init_record.reset_at(target), resync=resync)
                target.rollback()
                # A table a running resync has not reached yet waits as well: it has no progress
                # row of this resync, but the resync is about to replace its rows.
                queued = resync.reloading
                found = {k: replace(v, state="reloading") if k in queued else v
                         for k, v in found.items()}
                if resync.run is not None:
                    self._estimates = dict(resync.run.estimates)
        except _Stopping:
            raise
        except Exception as exc:  # noqa: BLE001 - the order is a help; verification goes on without it
            message = (getattr(exc, "what", None) or str(exc) or type(exc).__name__)[:300]
            if message != self._trust_error:
                event(self.log, logging.WARNING, "verification could not read which tables were reloaded; "
                      "it compares them in key order", error=message)
            self._trust_error = message
            try:
                target.rollback()
            except Exception:  # noqa: BLE001 - the next statement reports a lost connection
                pass
            return None
        self._trust_error = None
        return found

    def _order_by_trust(self, target: TargetDb) -> None:
        """The round's tables: first those not verified since their last reload or the last reset
        (never matched, differs, reloaded, reset), then the verified ones; a table a resync is
        reloading goes last. Key order within each."""
        assert self._pending is not None
        states = self._read_trust(target, self._pending)
        if not states:
            return

        def rank(key: str) -> int:
            found = states.get(key)
            if found is None or found.state == "verified":
                return 1
            return 2 if found.state == "reloading" else 0

        with self._lock:
            self._pending = sorted(self._pending, key=rank)

    def _reloading(self, target: TargetDb, key: str) -> bool:
        states = self._read_trust(target, [key])
        found = states.get(key) if states else None
        return found is not None and found.state == "reloading"

    def _verified(self, target: TargetDb, key: str) -> bool:
        """Whether the table counts as verified now. Not known counts as verified: no second pass."""
        states = self._read_trust(target, [key])
        found = states.get(key) if states else None
        return found is None or found.state == "verified"

    def _compare_again(self, key: str, why: str) -> bool:
        """Put ``key`` first again, once per round (H26). False when it was compared again already."""
        if key in self._again:
            return False
        self._again.add(key)
        with self._lock:
            assert self._pending is not None
            self._pending.insert(0, key)
        event(self.log, logging.INFO, "verification compares the table again", table=key, why=why)
        return True

    def _estimate(self, key: str) -> Optional[int]:
        """About how many rows the table has: what its last pass compared, else what the newest
        resync counted in DSQL, else the target's estimate (none for 0: a table never analyzed);
        None before any."""
        return self._rows_seen.get(key, self._estimates.get(key, self._server_estimates.get(key)))

    def _passed(self) -> None:
        """A pass ended (or failed): its seconds and its rows count for the round's rate (other6)."""
        with self._lock:
            if self._pass_started is not None:
                self._active += self._in_pass()
                self._round_rows += int((self._current or {}).get("rows") or 0)
            self._pass_started = self._pass_key = self._held_at = None

    def _progress(self, report: TableReport) -> None:
        with self._lock:
            if self._current is not None:
                self._current = {**self._current, "rows": report.rows_checked}

    # ------------------------------------------------------------------ the re-check (D94)

    def _due(self, verifier: TableVerifier) -> datetime:
        """When a pass's differences may be looked at again: ``RECHECK_DELAY_SECONDS`` after it
        last found one."""
        assert verifier.last_found_at is not None      # the pass counted differences
        return verifier.last_found_at + timedelta(seconds=self.RECHECK_DELAY_SECONDS)

    def _recheck_ready(self, dsql: TargetDb, target: TargetDb) -> bool:
        """At a table boundary: re-check the set-aside tables whose delay is over, or all of them
        when no table is left to compare or they keep ``MAX_WAITING_SUSPECTS`` differences (the
        round then waits for the last one's delay). False when none was due."""
        kept = sum(len(d.verifier.suspects) for d in self._deferred)
        rest = not self._pending or kept >= self.MAX_WAITING_SUSPECTS
        now = self._now()
        ready = [d for d in self._deferred if rest or d.due <= now]
        if ready:
            self._recheck_due(ready, dsql, target)
        return bool(ready)

    def _between_chunks(self, dsql: TargetDb, target: TargetDb) -> None:
        """Between two chunks of a pass (none of its transactions open, ``TableVerifier.between``):
        re-check the set-aside tables whose delay is over. A difference is then recorded about
        ``RECHECK_DELAY_SECONDS`` after its pass however long this one is (the decision of
        2026-12-24). The pass's clock stops meanwhile: the round's rate counts passes only (other6).
        A failure stops the pass as ``_OtherTables``: the round waits as after any failure, and it
        is not counted against this table (D72). While replication is behind they wait for the
        table boundary, where the round pauses for the lag and keeps them set aside: here the
        re-check would hold the pass while it polls the checkpoint (up to
        ``RECHECK_TIMEOUT_SECONDS``) and then likely record nothing (the review of 2026-12-24)."""
        now = self._now()
        ready = [d for d in self._deferred if d.due <= now]
        if not ready or self._lagging():
            return
        with self._lock:
            self._held_at = self._clock()
        try:
            self._recheck_due(ready, dsql, target)
        except _Stopping:
            raise
        except Exception as exc:
            raise _OtherTables(exc) from exc
        finally:
            with self._lock:
                if self._pass_started is not None and self._held_at is not None:
                    self._pass_started += self._clock() - self._held_at
                self._held_at = None

    def _recheck_due(self, ready: list[_Deferred], dsql: TargetDb, target: TargetDb) -> None:
        """Re-check ``ready`` (set-aside tables) and record what each found (``_conclude``): those
        not re-checked on their own in this round together, in one snapshot, then each of the
        others alone.

        A table whose re-check or record fails is handled as after a failure in its pass (D70,
        D72): it is compared again (its report may be rewritten already: ``apply_recheck``), and
        this raises, so that the round waits ``RETRY_SECONDS``, unless every such table is
        skipped. The failure counts against a table only when both connections answer and it was
        re-checked on its own; tables that failed together are re-checked on their own from then
        on, so that a healthy one never lands in ``failing_tables``. The target is rolled back
        after each failure: on PostgreSQL the transaction stays aborted, and the next table's
        statements would fail on it and count against that table (the review of 2026-12-24)."""
        together = [d for d in ready if d.key not in self._alone]
        groups = ([together] if together else []) + [[d] for d in ready if d.key in self._alone]
        failed: list[tuple[_Deferred, Exception, bool]] = []     # the table, the error, with others
        for group in groups:
            try:
                outcomes = self._recheck([d.verifier for d in group], target)
            except _Stopping:
                raise
            except Exception as exc:  # noqa: BLE001 - like a failure in their pass: compared again
                failed.extend((d, exc, len(group) > 1) for d in group)
                _rolled_back(target)
                continue
            for d, outcome in zip(group, outcomes):
                try:
                    self._conclude(d.key, d.verifier.report, d.found, outcome, target)
                except _Stopping:
                    raise
                except Exception as exc:  # noqa: BLE001 - record() on a lost connection: compared again
                    failed.append((d, exc, False))
                    _rolled_back(target)
                    continue
                with self._lock:
                    self._deferred = [w for w in self._deferred if w is not d]
        if not failed:
            return
        with self._lock:     # one step: round_tables_left counts them throughout
            assert self._pending is not None
            self._deferred = [w for w in self._deferred if all(w is not d for d, _, _ in failed)]
            self._pending[0:0] = [d.key for d, _, _ in failed]
        if not _answers(dsql) or not _answers(target):
            raise failed[0][1]          # not the tables' error: never counted
        retried: list[Exception] = []
        for d, exc, shared in failed:
            if shared:
                self._alone.add(d.key)
                retried.append(exc)
            elif not self._skip_failing(d.key, exc, dsql, target):
                retried.append(exc)
        if retried:
            raise retried[0]

    def _recheck(self, verifiers: Sequence[TableVerifier], target: TargetDb) -> list[_Recheck]:
        """Look at the passes' differences again once replication has certainly passed them.

        Waits until ``RECHECK_DELAY_SECONDS`` after the last of the passes last found a difference
        (at or after each one's own due time), then until the checkpoint shows that every shard
        has applied everything that arrived in Kinesis up to that moment. In the transaction of
        that checkpoint read (one snapshot: the session is REPEATABLE READ) it reads each table's
        kept keys' watermarks and live holds, and ``apply_recheck`` keeps the keys replication
        has not touched since. Not done when the shards do not get there within
        ``RECHECK_TIMEOUT_SECONDS``: then none is.

        No DSQL query: a key replication gave a change committed before the read was lag
        whatever DSQL holds now, and a key it did not change still differs from what DSQL had at
        the read."""
        last = max(verifiers, key=self._due)
        due = self._due(last)
        with self._lock:
            self.rechecking = {"table": last.report.table, "recheck_at": due.isoformat(), "keys": len(last.suspects),
                               "tables": len(verifiers)}
        try:
            while (left := (due - self._now()).total_seconds()) > 0:
                watchdog.note_wait("waiting to re-check verification differences")
                self._sleep(min(left, self.RECHECK_PING_SECONDS))
                target.fetchone("SELECT 1")
                target.rollback()           # not idle in a transaction while it sleeps
            deadline = self._clock() + self.RECHECK_TIMEOUT_SECONDS
            target.rollback()               # the checkpoint read below starts a new snapshot
            while True:
                progress = checkpoint.load_progress(target)
                through = checkpoint.applied_through(progress)
                if through is not None and through >= due:
                    seen = []
                    for verifier in verifiers:
                        keys = [s.pk for s in verifier.suspects]
                        table_key = verifier.mapping.target_key
                        seen.append((_watermarks(target, table_key, keys), _live_holds(target, table_key, keys)))
                    target.rollback()
                    return [_Recheck(v.apply_recheck(marks, held), due, (), True)
                            for v, (marks, held) in zip(verifiers, seen)]
                target.rollback()
                left = deadline - self._clock()
                if left <= 0:
                    behind = tuple(checkpoint.behind(progress, due))
                    return [_Recheck(False, due, behind, False) for _ in verifiers]
                watchdog.note_wait("waiting for every shard to pass the verification differences")
                self._sleep(min(self.RECHECK_POLL_SECONDS, left))
        finally:
            with self._lock:
                self.rechecking = None

    def _conclude(self, key: str, report: TableReport, found: int, outcome: Optional[_Recheck],
                  target: TargetDb) -> None:
        """What a pass, after its re-check if it had one (``outcome``), records. ``found``: the
        differences the pass counted (``apply_recheck`` rewrites the report's)."""
        with self._lock:
            self._failing.pop(key, None)
        if report.differences and report.lag_unknown:
            # The replicator did not pass the read time: the differences may be lag. Next round.
            event(self.log, logging.INFO, "verification inconclusive: replication did not catch up",
                  table=report.table, differences=report.differences)
            self._recorded_nothing(key, report, found)
            return
        if outcome is not None and not outcome.caught_up:
            # Not every shard got past the differences in time: they may be lag. Next round.
            event(self.log, logging.INFO, "verification inconclusive: replication did not catch up",
                  table=report.table, differences=found, recheck_at=outcome.due.isoformat(),
                  shards_behind=list(outcome.behind[:MAX_SAMPLES]))
            self._recorded_nothing(key, report, found)
            return
        if outcome is not None and not outcome.done:
            # Replication caught up, but nothing remained and some differences are not
            # known (rewritten since, held, or not kept): neither a match nor a mismatch.
            event(self.log, logging.INFO, "verification inconclusive after the re-check", table=report.table,
                  differences=found, **report.recheck_counts())
            if _only_rewritten(report) and self._compare_again(
                    key, "the re-check found only rows replication wrote since the pass read them"):
                self._note_extra_search(key, report)
                return
            self._recorded_nothing(key, report, found)
            return
        cleared = outcome is not None and not report.differences
        if cleared:
            event(self.log, logging.INFO, "verification differences cleared on re-check", table=report.table,
                  rechecked=report.rechecked, cleared=report.cleared)
        record(target, report)
        self._inconclusive.pop(key, None)
        if report.differences:
            self._round_mismatching += 1
            event(self.log, logging.WARNING, "verification found differences", table=report.table,
                  missing=report.missing, different=report.different, extra=report.extra,
                  samples=report.samples[:5], columns=report.columns, **report.recheck_counts())
        self._note_extra_search(key, report)
        if cleared and key not in self._again and not self._verified(target, key):
            # The match is as of the pass's first read, which a reload or a reset came after.
            self._compare_again(key, "the match it recorded is older than the table's last reload or "
                                     "checkpoint reset")

    def _recorded_nothing(self, key: str, report: TableReport, differences: int) -> None:
        """An inconclusive pass: the extra-row search was done all the same, so its list is kept
        up to date. A table that is inconclusive round after round gets no last-known-good and
        only shows as ``verify_stale`` after a day: from the second round in a row, warn."""
        self._note_extra_search(key, report)
        rounds = self._inconclusive[key] = self._inconclusive.get(key, 0) + 1
        if rounds >= 2:
            event(self.log, logging.WARNING, "verification of a table stays inconclusive", table=report.table,
                  rounds=rounds, differences=differences)

    def _note_extra_search(self, key: str, report: TableReport) -> None:
        """Keep ``extra_rows_not_checked`` up to date; log a table when it is first listed (or the
        reason changes), not every round: nothing changes it but the target's key type or keys."""
        why = report.reverse_skipped
        with self._lock:
            before = self._unsearched.get(key)
            if why is None:
                self._unsearched.pop(key, None)
            else:
                self._unsearched[key] = why[:300]
        if why is not None and before != why[:300]:
            event(self.log, logging.WARNING, "verification cannot search a table for extra rows; "
                  "no last-known-good is recorded for it", table=report.table, why=why[:300],
                  differences=report.differences)

    def _skip_failing(self, key: str, exc: Exception, dsql: TargetDb, target: TargetDb) -> bool:
        """True when ``key`` is skipped in this round: its comparison failed ``MAX_TABLE_ATTEMPTS``
        times while both connections answered. A connection that does not answer is not the
        table's fault and is never counted."""
        if not _answers(dsql) or not _answers(target):
            return False
        attempts = self._attempts[key] = self._attempts.get(key, 0) + 1
        if attempts < self.MAX_TABLE_ATTEMPTS:
            return False
        message = (getattr(exc, "what", None) or str(exc) or type(exc).__name__)[:300]
        with self._lock:
            assert self._pending is not None
            self._pending.remove(key)       # the first, unless a failed re-check went before it
            self._failing[key] = message
        event(self.log, logging.WARNING, "verification of a table keeps failing; skipped in this round",
              table=key, attempts=attempts, error=message)
        return True

    def _sleep(self, seconds: float) -> None:
        if self._stop_event.wait(seconds):
            raise _Stopping()


class _Stopping(Exception):
    pass


class _OtherTables(Exception):
    """A re-check between two chunks of a pass failed (``_between_chunks``): the round waits and
    retries, as after any failure, and the table being compared is not blamed for it (D72)."""

    def __init__(self, error: Exception) -> None:
        self.what = getattr(error, "what", None) or str(error) or type(error).__name__
        super().__init__(self.what)


class _Recheck(NamedTuple):
    done: bool                      # False: inconclusive, nothing is recorded
    due: datetime                   # every shard had to have applied what arrived before it
    behind: tuple[str, ...]         # the shards that had not, when it gave up
    caught_up: bool                 # every shard got there: the watermarks were read again


class _Deferred(NamedTuple):
    """A compared table whose differences wait for their re-check (in memory, like ``_pending``)."""

    key: str                        # the DSQL key
    verifier: TableVerifier         # the pass: its report, kept differences and mapping
    found: int                      # the differences it counted (``apply_recheck`` rewrites the report's)
    due: datetime                   # ``_due``: when they may be looked at again


def _only_rewritten(report: TableReport) -> bool:
    """After an inconclusive re-check: every difference it kept was on a row replication rewrote
    since the pass read it, and none was held or left out. A pass again reads what is there now."""
    return bool(report.changed_again) and not report.held and not report.not_rechecked


def _rolled_back(db: TargetDb) -> None:
    """After a failed statement: on PostgreSQL its transaction refuses every statement until a
    rollback. A connection that is lost stays so: the next statement, or ``_answers``, finds it."""
    try:
        db.rollback()
    except Exception:  # noqa: BLE001 - a lost connection: the failure's own error goes on
        pass


def _answers(db: TargetDb) -> bool:
    """The connection works (after a failed statement it needs a rollback first)."""
    try:
        db.rollback()
        db.fetchone("SELECT 1")
        db.rollback()
        return True
    except Exception:  # noqa: BLE001 - any failure means the error may not be the table's
        return False


def record(db: TargetDb, report: TableReport) -> None:
    """verify_log: last-known-good, or the mismatch (19-12, 19-13). Not lease-bound: it is evidence.

    Differences are a mismatch whatever was skipped: missing and different rows are real. Only a
    whole-table match is a match. A pass that did not search for target rows DSQL lacks
    (``--skip-extra-rows``, or a key that does not map back to DSQL) and found nothing records nothing:
    it is neither proof nor a difference (D91)."""
    if not report.complete:
        return
    if report.differences:
        verify_log.record_mismatch(db, report.table, report.detail())
    elif report.whole_table_match and report.as_of_ts_ns is not None:
        verify_log.record_match(db, report.table, report.as_of_ts_ns)
    else:
        return
    db.commit()


TrustReader = Callable[[TargetDb, Sequence[str]], Mapping[str, TableTrust]]


def _target_estimates(target: TargetDb, tables: Mapping[str, tuple[Any, TableMapping]]) -> dict[str, int]:
    """The target's own row estimate of each table (``target.server.estimated_rows_each``), 0 left
    out; ``{}`` when they cannot be read: an estimate is a help (other6)."""
    try:
        found = target_server.estimated_rows_each(target, [(m.target_schema, m.target_table)
                                                           for _, m in tables.values()])
    except Exception:  # noqa: BLE001 - the time left is a help; verification goes on without it
        return {}
    if not found:
        return {}
    return {key: found[(m.target_schema, m.target_table)] for key, (_, m) in tables.items()
            if found.get((m.target_schema, m.target_table))}


class _HasState(Protocol):
    def state(self) -> dict[str, Any]: ...


def summary(db: TargetDb, table_keys: Iterable[str], verifier: Optional[_HasState], *,
            enabled: bool) -> dict[str, Any]:
    """The ``verify`` block of the status document (design §9.1)."""
    keys = sorted(table_keys)
    found = verify_log.entries(db, keys)
    matched = [e for e in found.values() if e.last_match_at is not None]
    oldest = min(matched, key=lambda e: e.last_match_at) if matched else None  # type: ignore[arg-type,return-value]
    state = verifier.state() if verifier is not None else {}
    return {
        "enabled": enabled,
        "tables": len(keys),
        "verified": len(matched),
        "unverified": len(keys) - len(matched),
        **mismatches(found),
        "oldest_last_match_at": oldest.last_match_at.isoformat() if oldest and oldest.last_match_at else None,
        "oldest_table": oldest.table_key if oldest else None,
        **state,
    }


def mismatches(found: Mapping[str, verify_log.Entry]) -> dict[str, Any]:
    """The tables whose last recorded pass found differences: ``mismatching``, how many; of them
    ``mismatching_unwritten``, those whose differences are all on rows replication never wrote
    (canonical 4: status says so only when this equals ``mismatching``, ``status_cmd._never_wrote``;
    a record from before ``differences_on_written_rows`` is not counted: not known; status's --json
    leaves the key out, its schema does not change); and up to 20 by name. Status reads them at its
    own look with the trust states (``jobs.reloads``), not from the status document of up to a
    minute before: the verdict and ``--wait``'s end then judge the same records (the retest of
    2026-12-24: six records landed between two documents, and the wait ended READY on them)."""
    mismatching = [e for e in found.values() if e.mismatching]
    return {"mismatching": len(mismatching),
            "mismatching_unwritten": sum(1 for e in mismatching if e.written_differences == 0),
            "mismatching_tables": sorted(e.table_key for e in mismatching)[:20]}


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None


__all__ = ["ContinuousVerifier", "RowReport", "Suspect", "TableReport", "TableVerifier", "VerifySettings", "check_row",
           "mismatches", "record", "summary", "wait_for_canary"]
