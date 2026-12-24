# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run --dry-run``: the read and conversion path on real CDC records, writing nothing
(requirement 1-13), after the replicator's start judgement.

First the start judgement (``startup_plan``), as the replicator's account, as ``dfr run --check``
makes it. Before the clone (S15) it opens nothing and says so as run --check does (``[no_clone]``,
exit 1), as not yet (``dry run cannot run yet: no clone yet``; STYLE rule 1). Before the AWS
preparation it says that instead, as dfr does (``host_state.before_clone``: ``[aws_missing]`` or
``[cdc_not_active]`` with the preparation's step; the 2026-12-07 output review, finding NS1). When
``_dfr_meta`` is missing or at another version, replication is frozen, or Kinesis cannot be read
(refused, missing or out of reach), it stops there: nothing is read. Otherwise every open shard is
read from where the replicator would start (its checkpoint, a reset position or ``baseline.start``,
``retention.START_MARGIN`` before cutover_at: ``retention.initial_position``). Records are parsed,
chunked records reassembled in memory, values decoded, mapped (the mapping the replicator starts
with: the plan's) and encoded (``build_batch``), and each row is compared with the target's
watermark to tell whether the replicator would apply it or skip it as older. Nothing is written: no
target row, no checkpoint, no ``_dfr_meta`` row, no lease. It can run while replication is on.
UNIQUE conflicts and target constraint errors only show up when writing, so they are not predicted.

Stops at ``--duration``, at ``--max-records``, or when every shard is caught up. Failure samples
carry the record's position and a key hash, never values; quoted text and long numbers in
error messages are masked.

The screen (D34): the verdict, what needs a look (records that did not convert, records that are
not CDC records, tables the catalog cache does not know, no record read at all) and the plan's
items that block or need a look, each with its commands, and ``next:``. The title, the passed
checks, the facts, the failure samples and the per-table counts need ``--verbose``. Exit codes:
0 passed; 1 a conversion failed or the plan blocks (a freeze included); 3 Kinesis or the target out
of reach. ``--json`` keeps the earlier keys (``stopped``, ``tables``, ``written``, ``unparseable``,
``unmapped``, ``failure_samples`` …) with their meanings, and adds the report's (``verdict``,
``items``, ``next`` …); ``stopped`` is ``before reading`` when the plan stopped it, and ``out of
reach`` when the target or Kinesis stopped answering while it read.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Optional, TextIO

from .. import host_state
from ..apply import lww
from ..apply.batch import Batch, BufferedRecord, build_batch
from ..apply.encoding import EncodePolicy
from ..apply.errors import is_connection_loss
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError, TargetUnavailable
from ..mapping.model import MappingSet
from ..meta import checkpoint
from ..record import reassembly
from ..record.envelope import ChangeRecord, EnvelopeError, Fragment, parse_record
from ..redact import redact
from ..runnable import Command, dfr
from ..services import Services
from ..source import scan
from ..source.kinesis import IteratorPosition, KinesisRecord, KinesisThrottled, KinesisUnavailable
from ..source.retention import initial_position
from ..startup import StartupPlan, startup_plan
from ..target.db import TargetDb
from .check_cmd import _waits_for, login_report, margin_facts, no_clone_check, not_yet_sections
from .output import Check, cells, count, format_duration, listed, printable, prose_lines
from .report import Report, cannot_tell, print_report, render_json, verdict_text
from .startup_report import plan_checks, plan_report

CHUNK = 500
MAX_SAMPLES = 20
_QUOTED = re.compile(r"'[^']*'|\"[^\"]*\"")
_NUMBER = re.compile(r"\d{4,}")

COMMAND = SUBJECT = "dry run"
NOT_READ = "before reading"           # Reading.stopped when the plan stopped the dry run
OUT_OF_REACH = "out of reach"         # Reading.stopped when the target or Kinesis stopped answering mid-read
# The plan's items without which nothing can be read or converted: the dry run stops after the plan
# (and after the catalogs, when there are none to derive a mapping from).
STOPS = frozenset({"state_store", "frozen", "kinesis_unreachable", "kinesis_denied", "kinesis_missing",
                   "kinesis_error"})
AGAIN = dfr("run", "--dry-run", "--duration", "2m")
CONVERSION_NOTE = ("fix the mapping or the policy (policy.lossy, policy.fractional_seconds, policy.zero_date) "
                   "and try again; --verbose shows each record's error")
UNPARSEABLE_NOTE = ("the replicator sets such records aside as dead letters (runbook, Dead letters); --verbose "
                    "shows each record's error")
UNMAPPED_NOTE = ("the replicator reads the DSQL catalog again when it meets them; a table created in DSQL after "
                 "the cut over is not replicated until it is added (runbook, Adding and excluding tables)")
# The default screen's form of those three items (the 2026-12-18 redesign): a one-line row and one
# next:, the help of the item's code; the notes above, which point to --verbose and cite the
# guide, are the full rendering's (--verbose) and the record's. The next: of start's own sample
# when it fails (start_cmd's "read what to do").
READ_WHAT_TO_DO = "read what to do"
ROW_CELLS = 76 - len("  ✗ ")          # a row's text on one line, after its mark
NO_RECORDS_NOTE = "write a test row in DSQL, then run the dry run again"
UNREACHABLE_NOTES = {True: "try the dry run again once the target answers",
                     False: "Kinesis is out of reach or limits the calls: try the dry run again in a minute"}
OLDER_NOTE = ("'older' rows would be skipped by last-writer-wins: the target already has a newer change; "
              "UNIQUE and constraint errors only appear when writing")


def mask(message: str) -> str:
    """Error text without the values it may quote (1-13: samples exclude values)."""
    return _NUMBER.sub("#", _QUOTED.sub("'…'", message))[:300]


@dataclass
class TableTotals:
    converted: int = 0
    failed: Counter[str] = field(default_factory=Counter)
    skipped: int = 0
    would_apply: int = 0
    older: int = 0
    notes: int = 0

    def as_json(self) -> dict[str, Any]:
        return {"converted": self.converted, "failed": dict(self.failed), "skipped": self.skipped,
                "would_apply": self.would_apply, "older_than_target": self.older, "notes": self.notes}


@dataclass
class Shadow:
    tables: dict[str, TableTotals] = field(default_factory=lambda: defaultdict(TableTotals))
    records: int = 0
    unparseable: int = 0
    canary: int = 0
    unmapped: Counter[str] = field(default_factory=Counter)
    reassembled: int = 0
    samples: list[dict[str, Any]] = field(default_factory=list)
    fragments: dict[str, dict[int, str]] = field(default_factory=lambda: defaultdict(dict))
    mains: list[tuple[str, BufferedRecord, ChangeRecord]] = field(default_factory=list)

    @property
    def failures(self) -> int:
        return self.unparseable + sum(sum(t.failed.values()) for t in self.tables.values())

    def sample(self, table: str, code: str, shard: str, sequence: Optional[str], pk: Optional[str],
               message: str) -> None:
        if len(self.samples) < MAX_SAMPLES:
            self.samples.append({"table": table, "code": code, "shard": shard, "sequence_number": sequence,
                                 "key_sha256": hashlib.sha256(pk.encode()).hexdigest()[:16] if pk else None,
                                 "message": mask(message)})


@dataclass
class Reading:
    """How far the read got: the shards read and why it stopped (``before reading`` when the plan
    stopped it, ``out of reach`` when an outage interrupted it)."""

    shards: int = 0
    stopped: str = NOT_READ


def run_shadow(cfg: ReplicatorConfig, services: Services, *, seconds: float, records: int, out: TextIO,
               as_json: bool = False, clock: Callable[[], float] = time.monotonic,
               sleep: Callable[[float], None] = time.sleep, verbose: bool = False, config_label: str = "",
               color: bool = False, now: Optional[datetime] = None) -> int:
    """The start judgement, then the read and the conversion (the module docstring). Prints the
    report (``--json``: the document) and returns its exit code. ``now``: the plan's time (tests)."""
    started = clock()
    result = Shadow()
    reading = Reading()
    plan: Optional[StartupPlan] = None
    stop: Optional[Report] = None
    missing = host_state.before_clone(cfg, config_label or None, aws=getattr(services, "aws", None),
                                      state_dir=getattr(services, "state_dir", None))
    try:
        if missing is not None:
            raise missing
        db = services.open_target(cfg)
    except host_state.NoClone as err:
        stop = _no_clone(err, config_label=config_label)
    except ReplicatorError as err:
        down = host_state.taken_down(cfg, err, config_label or None, aws=getattr(services, "aws", None),
                                     state_dir=getattr(services, "state_dir", None))
        if down is not None:
            stop = _no_clone(down, config_label=config_label)
        elif isinstance(err, TargetUnavailable):
            stop = _unreachable(err, config_label=config_label, target=True)
        else:
            stop = _login(cfg, err, config_label=config_label)
    else:
        try:
            plan = startup_plan(cfg, services, db, now=now)
            if plan.catalogs is not None and not _stops(plan):
                _read(cfg, services, db, plan.catalogs.mappings, result, reading,
                      should_stop=_limits(clock, started, seconds, records, result, reading), records=records,
                      sleep=sleep)
        except TargetUnavailable as err:
            _interrupted(reading)
            stop = _unreachable(err, config_label=config_label, target=True)
        except (KinesisThrottled, KinesisUnavailable) as exc:
            _interrupted(reading)
            stream = getattr(exc, "stream_arn", None) or cfg.source.kinesis_stream_arn
            stop = _unreachable(ReplicatorError(f"a Kinesis call failed for {stream}",
                                                why=str(exc) or type(exc).__name__),
                                config_label=config_label, target=False)
        except Exception as exc:
            if not is_connection_loss(exc):
                raise
            _interrupted(reading)
            what = getattr(exc, "what", None) or str(exc).strip() or type(exc).__name__
            stop = _unreachable(TargetUnavailable("the connection to the target was lost", why=redact(what)),
                                config_label=config_label, target=True)
        finally:
            try:
                db.close()
            except Exception:  # noqa: BLE001 - the report is what matters; a lost connection closes badly
                pass
    document = _document(result, reading.shards, clock() - started, reading.stopped)
    if stop is not None:
        report = stop
    else:
        assert plan is not None
        report = dry_run_report(plan, document, config_label=config_label, verbose=verbose, now=now)
    if as_json:
        # Additive (FE2): the report's keys, then the earlier document's, with their names and meanings.
        out.write(json.dumps({**render_json(report), **document}, indent=2, default=str) + "\n")
    else:
        # Line 1 recorded and the full rendering kept where the record keeps any (print_report);
        # run --dry-run's own record holds no output (its samples' positions: main._captured).
        print_report(report, out, verbose=verbose, color=color)
    return report.exit_code


def _interrupted(reading: Reading) -> None:
    """An outage after the read began: ``stopped`` says so, not ``caught up``."""
    if reading.stopped != NOT_READ:
        reading.stopped = OUT_OF_REACH


def _stops(plan: StartupPlan) -> bool:
    """A plan item without which nothing can be read or converted (``STOPS``)."""
    return any(item.mark == "fail" and item.code in STOPS for item in plan.items)


def _limits(clock: Callable[[], float], started: float, seconds: float, records: int, result: Shadow,
            reading: Reading) -> Callable[[], bool]:
    def should_stop() -> bool:
        if clock() - started >= seconds:
            reading.stopped = "time limit"
            return True
        if result.records >= records:
            reading.stopped = "record limit"
            return True
        return False

    return should_stop


def _read(cfg: ReplicatorConfig, services: Services, db: TargetDb, mappings: MappingSet, result: Shadow,
          reading: Reading, *, should_stop: Callable[[], bool], records: int,
          sleep: Callable[[float], None]) -> None:
    """Every open shard from where the replicator would start, until ``should_stop`` or caught
    up."""
    reading.stopped = "caught up"
    progress = checkpoint.load_progress(db)
    db.rollback()
    policy = EncodePolicy.of(cfg.policy)
    kinesis = services.kinesis(cfg)
    initial = initial_position(cfg.baseline.start, cfg.baseline.cutover_at)     # the replicator's (START_MARGIN before)
    readers: list[tuple[str, Iterator[KinesisRecord]]] = []
    for shard in kinesis.list_shards():
        state = progress.get(shard.shard_id)
        if state is not None and state.closed:
            continue
        position = (IteratorPosition.after(state.sequence_number) if state and state.sequence_number
                    else checkpoint.start_position(state, initial) if state else initial)
        readers.append((shard.shard_id, scan.read(kinesis, shard.shard_id, position, should_stop=should_stop,
                                                  sleep=sleep)))
    reading.shards = len(readers)
    while readers and not should_stop():
        for shard_id, reader in list(readers):
            entries: list[BufferedRecord] = []
            try:
                while len(entries) < CHUNK and result.records + len(entries) < records:
                    record = next(reader)
                    entries.append(BufferedRecord.of(record))
            except StopIteration:
                readers.remove((shard_id, reader))
            result.records += len(entries)
            if entries:
                _process(db, shard_id, entries, mappings, policy, result)
            if should_stop():
                break
    _reassemble(db, mappings, policy, result, final=True)


def _process(db: TargetDb, shard_id: str, entries: list[BufferedRecord], mappings: MappingSet,
             policy: EncodePolicy, result: Shadow) -> None:
    for entry in entries:                     # chunked records: kept for in-memory reassembly
        try:
            parsed = parse_record(entry.data)
        except EnvelopeError:
            continue
        if isinstance(parsed, Fragment):
            result.fragments[parsed.chunk_id][parsed.index] = parsed.data
        elif parsed.type == "chunked":
            result.mains.append((shard_id, entry, parsed))
    _count(db, shard_id, build_batch(shard_id, entries, mappings, policy), mappings, result)
    _reassemble(db, mappings, policy, result, final=False)


def _count(db: TargetDb, shard_id: str, batch: Batch, mappings: MappingSet, result: Shadow) -> None:
    by_target = {m.target_key: k for k, m in mappings.tables.items() if m.target_key}
    stats = batch.stats
    result.canary += stats.canary
    for key, n in stats.skipped.items():
        result.tables[key].skipped += n
    for key, n in stats.unmapped.items():
        result.unmapped[key] += n
    for item in batch.dlq_items:
        entry = batch.entries[item.entry]
        if item.table_key is None:
            result.unparseable += 1
            result.sample("-", item.error_code, shard_id, entry.kinesis_sequence, None, item.message)
            continue
        table = by_target.get(item.table_key, item.table_key)
        result.tables[table].failed[item.error_code] += 1
        result.sample(table, item.error_code, shard_id, entry.kinesis_sequence, item.pk, item.message)
    for note in batch.notes:
        result.tables[by_target.get(note.table_key, note.table_key)].notes += 1
    stored = _watermarks(db, [(r.table_key, r.pk) for r in batch.rows])
    for row in batch.rows:
        totals = result.tables[row.source_key]
        totals.converted += 1
        known = stored.get((row.table_key, row.pk))
        if lww.wins(row.ts_ns, row.op == "delete", *(known or (None, False))):
            totals.would_apply += 1
        else:
            totals.older += 1
    # In-batch reduction kept the newest change of each key; the others were converted too.
    for row in batch.reduced:
        result.tables[row.source_key].converted += 1
        result.tables[row.source_key].older += 1


def _watermarks(db: TargetDb, keys: list[tuple[str, str]]) -> dict[tuple[str, str], tuple[int, bool]]:
    found: dict[tuple[str, str], tuple[int, bool]] = {}
    table = db.dialect.meta("watermark")
    for start in range(0, len(keys), CHUNK):
        part = keys[start:start + CHUNK]
        holes = ", ".join(["(%s, %s)"] * len(part))
        rows = db.fetchall(f"SELECT table_key, pk, ts_ns, deleted FROM {table} WHERE (table_key, pk) IN ({holes})",
                           [v for key in part for v in key])
        found.update({(str(r[0]), str(r[1])): (int(r[2]), bool(r[3])) for r in rows})
    db.rollback()
    return found


def _reassemble(db: TargetDb, mappings: MappingSet, policy: EncodePolicy, result: Shadow, *, final: bool) -> None:
    waiting = []
    for shard_id, entry, record in result.mains:
        pieces = {image: result.fragments.get(ref.chunk_id, {}) for image, ref in record.chunk_refs}
        if not all(len(pieces[image]) >= ref.total_fragments for image, ref in record.chunk_refs):
            if final:
                table = record.source.table_key
                result.tables[table].failed["chunked_incomplete"] += 1
                result.sample(table, "chunked_incomplete", shard_id, entry.kinesis_sequence, None,
                              "fragments did not all arrive before the dry run stopped")
            else:
                waiting.append((shard_id, entry, record))
            continue
        images: dict[str, str] = {}
        problem = None
        for image, ref in record.chunk_refs:
            text = reassembly.join([pieces[image][i] for i in sorted(pieces[image])])
            if reassembly.checksum(text) != ref.crc32c:
                problem = "crc32c_mismatch"
            images[image] = text
        table = record.source.table_key
        if problem is None:
            try:
                data = reassembly.synthesize(entry.raw_text(), images)
            except reassembly.ReassemblyError:
                problem = reassembly.ReassemblyError.code
        if problem is not None:
            result.tables[table].failed[problem] += 1
            result.sample(table, problem, shard_id, entry.kinesis_sequence, None, "chunked record could not be rebuilt")
            continue
        result.reassembled += 1
        synthetic = BufferedRecord(f"chunk:{entry.sequence_number}", entry.arrival, data)
        _count(db, shard_id, build_batch(shard_id, [synthetic], mappings, policy), mappings, result)
    result.mains = waiting


def _document(result: Shadow, shards: int, elapsed: float, stopped: str) -> dict[str, Any]:
    return {"schema_version": 1, "shards": shards, "records": result.records, "seconds": round(elapsed, 3),
            "stopped": stopped, "written": 0, "unparseable": result.unparseable, "canary": result.canary,
            "reassembled": result.reassembled, "unmapped": dict(result.unmapped),
            "tables": {k: v.as_json() for k, v in sorted(result.tables.items())},
            "failure_samples": result.samples, "failures": result.failures}


# ----------------------------------------------------------------------------- the report


def _sample_line(sample: dict[str, Any], *, table: bool) -> str:
    """A failure sample as a detail line: the masked error, then where the record is and its key's
    hash."""
    what = (f"{printable(sample['table'])} " if table else "") + f"{sample['code']}: {printable(sample['message'])}"
    key = f", key sha256 {sample['key_sha256']}" if sample["key_sha256"] else ""
    return f"{what} (shard {sample['shard']}, sequence {sample['sequence_number'] or '-'}{key})"


def _codes(failed: dict[str, int]) -> str:
    return ", ".join(f"{code} {n:,}" for code, n in sorted(failed.items()))


def _row(*forms: str) -> str:
    """The first of ``forms`` (longest first) that fits a row's one line, else the last."""
    return next((form for form in forms if cells(form) <= ROW_CELLS), forms[-1])


def _help_step(code: str) -> tuple[str, tuple[Command, ...]]:
    """An item's step on the default screen: the help of its code (``dfr help <code>``), what the
    runbook's row says to do."""
    return READ_WHAT_TO_DO, (dfr("help", code),)


def conversion_checks(doc: dict[str, Any]) -> list[Check]:
    """What the read found, as report items: records that did not convert (one item for every
    table), records that are not CDC records, tables the catalog cache does not know, and no record
    of a replicated table at all; a passed item when every record converted. The first three have
    a one-line row and a step for the default screen (``Check.short``, ``Check.step``); their notes,
    the samples and the codes are the full rendering's."""
    checks: list[Check] = []
    tables = doc["tables"]
    failing = {name: t for name, t in tables.items() if t["failed"]}
    converted = sum(t["converted"] for t in tables.values())
    failed = sum(sum(t["failed"].values()) for t in tables.values())
    if failing:
        names = [f"{printable(name)} ({_codes(t['failed'])})" for name, t in failing.items()]
        # No colon in the item's lines: a wrapped line ending in one reads as a remedy's label.
        first = f"{count(failed, 'record')} did not convert in {listed(names, 3)}"
        samples = [_sample_line(s, table=True) for s in doc["failure_samples"] if s["table"] in failing]
        short = _row(first, f"{count(failed, 'record')} did not convert in {listed([printable(n) for n in failing], 3)}",
                     f"{count(failed, 'record')} did not convert in {count(len(failing), 'table')}")
        checks.append(Check("fail", "conversion", "\n".join([first, *samples]), CONVERSION_NOTE, (AGAIN,),
                            "conversion_failed", short=short, step=_help_step("conversion_failed")))
    elif converted:
        replicated = sum(1 for t in tables.values() if t["converted"])
        checks.append(Check("ok", "conversion",
                            f"{count(converted, 'record')} of {count(replicated, 'table')} converted, none failed"))
    if doc["unparseable"]:
        samples = [_sample_line(s, table=False) for s in doc["failure_samples"] if s["table"] == "-"]
        unparseable = doc["unparseable"]
        what = "is not a CDC record" if unparseable == 1 else "are not CDC records"
        first = f"{count(unparseable, 'record')} {what} the replicator can read"
        checks.append(Check("fail", "records", "\n".join([first, *samples]), UNPARSEABLE_NOTE, (), "unparseable",
                            short=first, step=_help_step("unparseable")))
    if doc["unmapped"]:
        names = [f"{printable(name)} {n:,}" for name, n in doc["unmapped"].items()]
        text = f"records of {count(len(names), 'table')} the DSQL catalog cache does not know ({listed(names, 3)})"
        short = _row(text, f"records of {count(len(names), 'table')} the DSQL catalog cache does not know")
        checks.append(Check("warn", "tables", text, UNMAPPED_NOTE, (), "unmapped_tables", short=short,
                            step=_help_step("unmapped_tables")))
    if converted + failed == 0:
        text = ("no CDC record was read: the conversion of your tables was not checked" if not doc["records"]
                else f"no CDC record of a replicated table was read ({doc['records']:,} read): the conversion of "
                     "your tables was not checked")
        checks.append(Check("warn", "CDC records", text, NO_RECORDS_NOTE, (AGAIN,), "no_records"))
    return checks


def table_lines(doc: dict[str, Any]) -> list[str]:
    """The per-table counts (``--verbose``): at most 76 columns, a long name on a line of its own."""
    width = 30
    lines = [f"  {'table':<{width}}{'converted':>10}{'failed':>7}{'skipped':>8}{'would apply':>12}{'older':>7}"]
    for table, t in doc["tables"].items():
        name = printable(table)
        if len(name) >= width:
            lines.append(f"  {name}")
            name = ""
        failed = sum(t["failed"].values())
        lines.append(f"  {name:<{width}}{t['converted']:>10,}{failed:>7,}{t['skipped']:>8,}{t['would_apply']:>12,}"
                     f"{t['older_than_target']:>7,}")
        lines += [f"    failed {code}: {n:,}" for code, n in sorted(t["failed"].items())]
    if doc["unmapped"]:
        unknown = ", ".join(f"{printable(k)} ({v:,})" for k, v in doc["unmapped"].items())
        lines += prose_lines(f"not in the DSQL catalog: {unknown}", indent=2, hang=4, width=76)
    lines.append(f"  unparseable {doc['unparseable']:,} · canary {doc['canary']:,} · chunked reassembled "
                 f"{doc['reassembled']:,}")
    lines += prose_lines(OLDER_NOTE, indent=2, hang=2, width=76)
    return lines


def sample_counts(document: dict[str, Any]) -> tuple[int, int, int]:
    """What a dry run's document converted: (records converted, tables with a record, records failed)."""
    tables = document.get("tables") or {}
    converted = sum(int(t.get("converted", 0)) for t in tables.values())
    failed = sum(sum(int(n) for n in (t.get("failed") or {}).values()) for t in tables.values())
    read = sum(1 for t in tables.values() if t.get("converted") or t.get("failed"))
    return converted, read, failed


def _counted(n: int, one: str, many: str) -> str:
    return f"{n:,} {one if n == 1 else many}"


def sample_line(document: dict[str, Any]) -> str:
    """The dry run in one line, as dfr start shows its sample (S13): ``1,204 records of 12 tables
    converted, none failed``, ``37 of 1,241 records of 12 tables did not convert``, or that no record
    of a replicated table was read."""
    converted, tables, failed = sample_counts(document)
    if failed:
        return (f"{failed:,} of {_counted(converted + failed, 'record', 'records')} of "
                f"{_counted(tables, 'table', 'tables')} did not convert")
    if converted:
        return (f"{_counted(converted, 'record', 'records')} of {_counted(tables, 'table', 'tables')} converted, "
                "none failed")
    return "no CDC record of a replicated table was read"


def _exit_code(plan: StartupPlan, checks: Sequence[Check]) -> int:
    """0 passed; 1 a conversion failed or the plan blocks; 3 when every fail is an outage."""
    unchecked = {item.code for item in plan.items if item.mark == "fail" and item.unchecked}
    fails = [check for check in checks if check.state == "fail"]
    if any(check.code not in unchecked for check in fails):
        return 1
    return 3 if fails else 0


def dry_run_report(plan: StartupPlan, doc: dict[str, Any], *, config_label: str, verbose: bool = False,
                   now: Optional[datetime] = None) -> Report:
    """The dry run as a report: what the read found (``doc``: the JSON document), then the plan's
    items (``plan_checks``); the plan's facts, and its ``next:`` (start replication, before its
    deadline) when nothing blocks; the per-table counts as a section with ``--verbose``."""
    read = doc["stopped"] != NOT_READ
    checks = [*(conversion_checks(doc) if read else []), *map(_again, plan_checks(plan))]
    exit_code = _exit_code(plan, checks)
    fails = [check for check in checks if check.state == "fail"]
    if exit_code == 3:
        verdict = cannot_tell(SUBJECT, fails[0].detail.splitlines()[0])        # X3, STYLE rule 5
    else:
        what = (f"{count(doc['records'], 'record')} from {count(doc['shards'], 'shard')} in "
                f"{format_duration(doc['seconds'])} "
                f"(stopped: {doc['stopped']}), nothing was written" if read else "nothing was read or written")
        verdict = f"{verdict_text(SUBJECT, checks)}; {what}"
    base = plan_report(plan, config_label=config_label, command=COMMAND, now=now)
    note, commands = (base.next_note, base.next) if not fails else (None, ())
    return Report(command=COMMAND, config=config_label, checks=checks, facts=margin_facts(base.facts),
                  next_note=note, next=commands, verdict=verdict, subject=SUBJECT, exit_code=exit_code,
                  data={"plan": base.data},
                  sections=[("", table_lines(doc))] if read and verbose else [])


def _again(check: Check) -> Check:
    """The plan's Kinesis outage, with the dry run's remedy: not how replication is doing (``dfr
    status``), but the dry run again in a minute."""
    if check.code != "kinesis_unreachable":
        return check
    return replace(check, action=UNREACHABLE_NOTES[False], commands=(AGAIN,))


def _unreachable(err: ReplicatorError, *, config_label: str, target: bool) -> Report:
    """The target or Kinesis out of reach: ``dry run cannot tell: the target does not answer``, exit 3."""
    code, label = ("target_unreachable", "target") if target else ("kinesis_unreachable", "Kinesis stream")
    detail = err.what + (f"\n{err.why}" if err.why else "")
    check = Check("fail", label, detail, UNREACHABLE_NOTES[target], (AGAIN,), code, kind="unavailable")
    subject = "the target does not answer" if target else "Kinesis does not answer"
    return Report(command=COMMAND, config=config_label, checks=[check], verdict=cannot_tell(SUBJECT, subject),
                  subject=SUBJECT, exit_code=3, data={"plan": None})


def _login(cfg: ReplicatorConfig, err: ReplicatorError, *, config_label: str) -> Report:
    """The target refused the replicator's account (credentials, TLS, an unknown database): a "no",
    exit 1, with ``dfr run --check``'s item and commands."""
    checks = login_report(cfg, err, config_label=config_label).checks
    return Report(command=COMMAND, config=config_label, checks=checks,
                  verdict=f"{verdict_text(SUBJECT, checks)}; nothing was read or written", subject=SUBJECT,
                  exit_code=1, data={"plan": None})


def _no_clone(err: host_state.NotYet, *, config_label: str) -> Report:
    """Before the clone (S15): ``dfr run --check``'s ``[no_clone]`` item, exit 1, no connection made
    and nothing read (dfr start's sample never gets here: its check refuses first). Its verdict says
    not yet, not failed (STYLE rule 1; the 2026-12-07 output review, finding F6). Before the AWS
    preparation the item is dfr's (NS1), its admin shell block a section after it. After a teardown
    (``host_state.TakenDown``) the item is the teardown's."""
    return Report(command=COMMAND, config=config_label, checks=[no_clone_check(err)],
                  verdict=f"{err.cannot_run(SUBJECT)}; nothing was read or written", subject=SUBJECT, exit_code=1,
                  sections=not_yet_sections(err), data={"plan": None, **_waits_for(err)})


__all__ = ["AGAIN", "COMMAND", "STOPS", "Shadow", "conversion_checks", "dry_run_report", "mask", "run_shadow",
           "sample_counts", "sample_line", "table_lines"]
