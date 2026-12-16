# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checks ``rollback`` makes before the application gets the target (requirements 20-16~19;
design §11, D38).

- Orphans: replication runs with FK checks off (20-1), so a child row can arrive before its
  parent or outlive it. Each FK of a replicated table is scanned in primary-key chunks.
- Whether DSQL enforces the same FK (20-16-1). If it does not, an orphan may exist in DSQL
  too; sample keys are looked up there. An orphan DSQL has as well is not a replication error.
  When there are more orphans than samples, the last verifications of the child and the parent
  table have to speak for the rest (``verification_coverage``, D87).
- Global settings: FK checks or the replica role set beyond the session (20-19).
- Saved triggers: can each one be created again on the table as it is now (20-19)?
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Optional

from ..mapping.model import MappingSet, TableMapping
from ..meta.verify_log import Entry
from ..source import dsql_rows
from .catalog import CatalogSnapshot, ForeignKeyInfo, TableInfo
from .db import TargetDb
from .rows import KeyRoundTripError, decoded_key
from .triggers import SavedTrigger

CHUNK_ROWS = 10_000
MAX_SAMPLES = 20
# verify's ``margin_ns``: a row whose watermark is this close before its chunk's read time was not
# compared ("changed after read") and the pass still recorded a match, so changes are counted
# from this much before the time the match is valid as of.
VERIFY_MARGIN_NS = 1_000_000_000


# --------------------------------------------------------------------------- orphans


@dataclass(frozen=True)
class Coverage:
    """Whether the last verifications of the child and parent tables speak for the orphans the
    samples did not reach, and the reason in words for the report."""

    covers: bool
    reason: str
    unsearchable: bool = False      # a table verify cannot search for target rows DSQL lacks (D91)

    def as_json(self) -> dict[str, Any]:
        return {"covers": self.covers, "reason": self.reason}


@dataclass
class OrphanScan:
    table_key: str                  # target child "schema.table"
    source_key: str                 # DSQL child
    constraint: str
    columns: tuple[str, ...]
    ref_table: str                  # target parent
    ref_columns: tuple[str, ...]
    source_enforced: Optional[bool]  # DSQL has the same FK; None: DSQL catalog unknown
    rows_scanned: int = 0
    orphans: int = 0
    samples: list[tuple[Any, ...]] = field(default_factory=list)      # target child keys
    in_dsql: dict[str, str] = field(default_factory=dict)            # sample (display) -> finding
    error: Optional[str] = None
    coverage: Optional[Coverage] = None     # set only when ``needs_coverage``
    ref_source_key: Optional[str] = None    # DSQL parent, set with ``coverage`` when replicated

    @property
    def name(self) -> str:
        return f"{self.table_key}.{self.constraint}"

    @property
    def confirmed_in_dsql(self) -> int:
        return sum(1 for v in self.in_dsql.values() if v == "orphan in DSQL too")

    @property
    def samples_in_dsql(self) -> bool:
        """DSQL was asked about every sample and has each one as an orphan too."""
        return bool(self.samples) and self.confirmed_in_dsql == len(self.samples)

    @property
    def unsampled(self) -> int:
        return max(self.orphans - len(self.samples), 0)

    @property
    def needs_coverage(self) -> bool:
        """Every sample is an orphan in DSQL too, but there are more orphans than samples: only
        the child and parent tables' last verifications can speak for the rest."""
        return (self.error is None and self.source_enforced is False and self.unsampled > 0
                and self.samples_in_dsql)

    @property
    def blocking(self) -> bool:
        """Orphans only DSQL can explain are not replication errors (20-16-1). Every sample must
        be an orphan in DSQL too, and orphans beyond the samples need the child and parent
        tables' last verifications to cover them."""
        if self.error is not None:
            return True
        if not self.orphans:
            return False
        if self.source_enforced is not False or not self.samples_in_dsql:
            return True
        return self.unsampled > 0 and not (self.coverage is not None and self.coverage.covers)

    def as_json(self) -> dict[str, Any]:
        return {"table": self.table_key, "constraint": self.constraint, "columns": list(self.columns),
                "references": self.ref_table, "ref_columns": list(self.ref_columns),
                "source_enforced": self.source_enforced,
                "rows_scanned": self.rows_scanned, "orphans": self.orphans,
                "samples": [key_label(k) for k in self.samples], "in_dsql": self.in_dsql,
                "verification": self.coverage.as_json() if self.coverage is not None else None,
                "blocking": self.blocking, "error": self.error}


def verification_coverage(entry: Optional[Entry], changes_since: Callable[[int], int], *,
                          cutover_ns: Optional[int], horizon_ns: int, table: str = "child",
                          unsearched: Optional[str] = None) -> Coverage:
    """Whether one table's last verification speaks for orphans the samples did not reach.

    That pass compared the table's rows with DSQL and found no difference, valid as of the DSQL
    time ``T`` (``last_match_ts_ns``). If replication has changed none of its rows since, its
    rows on the target are the ones DSQL had at ``T``. For the child table: every orphan on the
    target was a row DSQL had with the same foreign key values. For the parent table: DSQL had
    no parent row the target lacks, so those values had no parent in DSQL either. The samples
    are the lowest keys and stand for nothing beyond themselves; both tables must be covered.
    Only a pass that also searched the whole table for target rows DSQL lacks is recorded as a
    match (D91): ``verify --skip-extra-rows`` and a key that does not map back to DSQL record none.
    ``unsearched`` is why verify cannot search the table now (``verify_log.unsearched``): a match
    from before then does not speak for target-only rows. A key that does not map back is often
    one replication could not have written, a target-only row.

    ``T`` must be after the cut over when it is known (``cutover_ns``), and not older than
    ``horizon_ns``, the newest cutoff watermark GC may have used: a change older than that
    cutoff may have lost its watermark and would not be counted. ``changes_since(t)`` counts the
    table's watermarks newer than ``t``, from verify's margin before ``T`` (rows changed within
    it were skipped, not compared); it is called last, only when nothing else rules the
    verification out."""
    if unsearched is not None:
        return Coverage(False, f"the {table} table cannot be searched for target rows DSQL lacks ({unsearched})",
                        unsearchable=True)
    if entry is None or entry.last_match_at is None or entry.last_match_ts_ns is None:
        return Coverage(False, f"the {table} table has never matched DSQL")
    if entry.mismatching:
        return Coverage(False, f"the {table} table differed from DSQL at its last verification")
    as_of = entry.last_match_ts_ns
    if cutover_ns is not None and as_of < cutover_ns:
        return Coverage(False, f"the {table} table last matched DSQL before the cut over (baseline.cutover_at)")
    if as_of < horizon_ns:
        return Coverage(False, f"the {table} table last matched DSQL too long ago to count its changes since "
                               "(watermark cleanup)")
    changed = changes_since(as_of - VERIFY_MARGIN_NS - 1)
    if changed:
        rows = f"{changed:,} row" + ("" if changed == 1 else "s")     # STYLE rule 3: no "(s)"
        return Coverage(False, f"the {table} table has changed since its last match ({rows})")
    return Coverage(True, f"the {table} table matched DSQL at its last verification "
                          f"({entry.last_match_at:%Y-%m-%d %H:%M:%S} UTC) with no change since")


def both_cover(child: Coverage, parent: Callable[[], Coverage]) -> Coverage:
    """The child's coverage and then, only if it covers, the parent's: both must cover."""
    if not child.covers:
        return child
    other = parent()
    return Coverage(True, f"{child.reason}, and {other.reason}") if other.covers else other


def key_label(key: Sequence[Any]) -> str:
    return " | ".join(str(v) for v in key)


def _dsql_fk(mappings: MappingSet, mapping: TableMapping, fk: ForeignKeyInfo,
             dsql: Optional[CatalogSnapshot]) -> Optional[bool]:
    """Whether DSQL declares the same FK: same (mapped) columns and the DSQL table that maps to
    the target parent. None when the DSQL catalog or the mapping cannot tell."""
    if dsql is None or mapping.source_key not in dsql.tables:
        return None
    columns = []
    for name in fk.columns:
        mapped = mapping.column(name)
        if mapped is None:
            return False
        columns.append(mapped.source_name)
    parents = [m for m in mappings.tables.values() if m.target_key == fk.ref_table]
    if not parents:
        return None
    parent_keys = {m.source_key for m in parents}
    for candidate in dsql.tables[mapping.source_key].foreign_keys:
        if candidate.ref_table in parent_keys and set(candidate.columns) == set(columns):
            return True
    return False


def _q(db: TargetDb, key: str) -> str:
    schema, table = key.split(".", 1)
    return f"{db.dialect.ident(schema)}.{db.dialect.ident(table)}"


def scan_orphans(db: TargetDb, mappings: MappingSet, target: CatalogSnapshot, dsql: Optional[CatalogSnapshot], *,
                 chunk_rows: int = CHUNK_ROWS, pace: Callable[[], None] = lambda: None) -> list[OrphanScan]:
    """Every FK of every replicated target table, scanned in chunks of the child's primary key."""
    scans: list[OrphanScan] = []
    for mapping in sorted(mappings.tables.values(), key=lambda m: m.target_key):
        if not mapping.replicable:
            continue
        table = target.tables.get(mapping.target_key)
        if table is None or not table.foreign_keys:
            continue
        for fk in table.foreign_keys:
            scan = OrphanScan(mapping.target_key, mapping.source_key, fk.name, fk.columns, fk.ref_table,
                              fk.ref_columns, _dsql_fk(mappings, mapping, fk, dsql))
            try:
                _scan(db, table, fk, scan, chunk_rows, pace)
            except Exception as exc:  # noqa: BLE001 - reported per FK; a failed scan blocks apply
                db.rollback()
                scan.error = str(exc).strip()[:300]
            scans.append(scan)
    return scans


def _scan(db: TargetDb, table: TableInfo, fk: ForeignKeyInfo, scan: OrphanScan, chunk_rows: int,
          pace: Callable[[], None]) -> None:
    d = db.dialect
    if not table.pk:
        raise ValueError(f"{table.key} has no primary key to scan by")
    child, parent = _q(db, table.key), _q(db, fk.ref_table)
    pk = ", ".join(f"c.{d.ident(c)}" for c in table.pk)
    joined = " AND ".join(f"p.{d.ident(r)} = c.{d.ident(c)}" for c, r in zip(fk.columns, fk.ref_columns))
    present = " AND ".join(f"c.{d.ident(c)} IS NOT NULL" for c in fk.columns)     # MATCH SIMPLE
    orphan = f"{present} AND NOT EXISTS (SELECT 1 FROM {parent} p WHERE {joined})"
    holes = "(" + ", ".join(["%s"] * len(table.pk)) + ")"
    cursor: Optional[tuple[Any, ...]] = None
    while True:
        pace()
        after, params = ("1=1", []) if cursor is None else (f"({pk}) > {holes}", list(cursor))
        offset = f"LIMIT {chunk_rows - 1}, 1" if d.is_mysql else f"LIMIT 1 OFFSET {chunk_rows - 1}"
        bound = db.fetchone(f"SELECT {pk} FROM {child} c WHERE {after} ORDER BY {pk} {offset}", params)
        upper, upper_params = ("", []) if bound is None else (f" AND ({pk}) <= {holes}", list(bound))
        where = f"{after}{upper}"
        row = db.fetchone(f"SELECT count(*), sum(CASE WHEN {orphan} THEN 1 ELSE 0 END) FROM {child} c WHERE {where}",
                          params + upper_params)
        assert row is not None
        rows, found = int(row[0] or 0), int(row[1] or 0)
        scan.rows_scanned += rows
        if found:
            scan.orphans += found
            room = MAX_SAMPLES - len(scan.samples)
            if room > 0:
                scan.samples += [tuple(r) for r in db.fetchall(
                    f"SELECT {pk} FROM {child} c WHERE {where} AND {orphan} ORDER BY {pk} LIMIT {room}",
                    params + upper_params)]
        db.rollback()
        if bound is None:
            return
        cursor = tuple(bound)


def confirm_in_dsql(dsql: Any, scans: Sequence[OrphanScan], mappings: MappingSet, dsql_catalog: CatalogSnapshot,
                    engine: str) -> None:
    """For FKs DSQL does not enforce: is each sample orphan an orphan in DSQL too (20-16-1)?"""
    by_target = {m.target_key: m for m in mappings.tables.values() if m.replicable}
    for scan in scans:
        if scan.source_enforced is not False or not scan.samples:
            continue
        child_map, parent_map = by_target.get(scan.table_key), by_target.get(scan.ref_table)
        child_info = dsql_catalog.tables.get(scan.source_key)
        if child_map is None or parent_map is None or child_info is None \
                or parent_map.source_key not in dsql_catalog.tables:
            for key in scan.samples:
                scan.in_dsql[key_label(key)] = "unknown: the parent table is not replicated"
            continue
        parent_info = dsql_catalog.tables[parent_map.source_key]
        child_columns = [child_map.column(c) for c in scan.columns]
        parent_columns = [parent_map.column(r) for r in scan.ref_columns]
        if any(c is None for c in child_columns + parent_columns):
            for key in scan.samples:
                scan.in_dsql[key_label(key)] = "unknown: an FK column is not replicated"
            continue
        fk_columns = [c.source_name for c in child_columns if c is not None]
        ref_columns = [c.source_name for c in parent_columns if c is not None]
        for key in scan.samples:
            label = key_label(key)
            try:
                scan.in_dsql[label] = _dsql_finding(dsql, child_map, child_info, parent_info, fk_columns, ref_columns,
                                                    key, engine)
            except KeyRoundTripError as exc:
                scan.in_dsql[label] = f"unknown: {exc}"
            except Exception as exc:  # noqa: BLE001 - DSQL may be down: the finding stays unknown
                dsql.rollback()
                scan.in_dsql[label] = f"unknown: {str(exc).strip()[:120]}"


def _dsql_finding(dsql: Any, child_map: TableMapping, child: TableInfo, parent: TableInfo, fk_columns: list[str],
                  ref_columns: list[str], key: Sequence[Any], engine: str) -> str:
    values = decoded_key(key, child_map, engine)
    pk_columns = [c.source_name for c in child_map.pk_columns]
    by_name = {c.name: c for c in child.columns}
    q = dsql_rows.quote
    condition = " AND ".join(f"c.{q(name)} = %s::{by_name[name].type}" for name in pk_columns)
    joined = " AND ".join(f"p.{q(r)} = c.{q(f)}" for f, r in zip(fk_columns, ref_columns))
    row = dsql.fetchone(f"SELECT EXISTS (SELECT 1 FROM {dsql_rows.table_name(parent)} p WHERE {joined}) "
                        f"FROM {dsql_rows.table_name(child)} c WHERE {condition}",
                        [dsql_rows._bind(by_name[n], v) for n, v in zip(pk_columns, values)])
    dsql.commit()
    if row is None:
        return "row not in DSQL"
    return "parent exists in DSQL" if row[0] else "orphan in DSQL too"


# --------------------------------------------------------------------------- global settings


def global_settings(db: TargetDb) -> list[str]:
    """Settings that should be per replication session but are set more widely (20-19).
    ``db`` must be a connection without the replication session settings."""
    found: list[str] = []
    if db.dialect.is_mysql:
        row = db.fetchone("SELECT @@GLOBAL.foreign_key_checks")
        db.rollback()
        if row is not None and int(row[0]) == 0:
            found.append("@@GLOBAL.foreign_key_checks is 0: the application's writes would not check foreign keys "
                         "(SET PERSIST foreign_key_checks = 1, or fix the parameter group)")
        return found
    rows = db.fetchall(
        "SELECT d.datname, r.rolname FROM pg_db_role_setting s LEFT JOIN pg_database d ON d.oid = s.setdatabase "
        "LEFT JOIN pg_roles r ON r.oid = s.setrole "
        "WHERE position('session_replication_role' in array_to_string(s.setconfig, ',')) > 0")
    row = db.fetchone("SELECT setting, source FROM pg_settings WHERE name = 'session_replication_role'")
    db.rollback()
    for database, role in rows:
        scope = (f"role {role} in database {database}" if role and database else
                 f"role {role}" if role else f"database {database}")
        reset = (f"ALTER ROLE {role}" + (f" IN DATABASE {database}" if database else "") if role
                 else f"ALTER DATABASE {database}") + " RESET session_replication_role"
        found.append(f"session_replication_role is set for {scope}: the application's sessions would skip "
                     f"triggers and foreign keys ({reset})")
    if not rows and row is not None and row[0] != "origin":
        found.append(f"session_replication_role is {row[0]} outside replication sessions (source: {row[1]}): "
                     "the application's sessions would skip triggers and foreign keys")
    return found


# --------------------------------------------------------------------------- saved triggers

_COLUMN_REF = re.compile(r"\b(?:NEW|OLD)\s*\.\s*(`[^`]+`|\w+)", re.IGNORECASE)


@dataclass(frozen=True)
class TriggerCheck:
    trigger: str
    table_key: str
    problems: tuple[str, ...]
    definer: Optional[str]

    def as_json(self) -> dict[str, Any]:
        return {"trigger": self.trigger, "table": self.table_key, "problems": list(self.problems),
                "definer": self.definer}


def trigger_compatibility(db: TargetDb, saved: Sequence[SavedTrigger], target: CatalogSnapshot) -> list[TriggerCheck]:
    """Whether each saved trigger can be created again (20-19): its table exists, no trigger of the
    same name does, and the NEW./OLD. columns it uses still exist. Creating it is the only full
    test; ``rollback --apply`` reports what fails then."""
    checks = []
    for item in saved:
        problems: list[str] = []
        schema, name = item.name.split(".", 1)
        table = target.tables.get(item.table_key)
        if table is None:
            problems.append(f"table {item.table_key} no longer exists")
        else:
            columns = {c.name.lower() for c in table.columns}
            missing = sorted({m.strip("`") for m in _COLUMN_REF.findall(item.statement)
                              if m.strip("`").lower() not in columns})
            if missing:
                # One noun, not "column(s)" (the 2026-12-07 output review, STYLE rule 3).
                columns_word = "a column" if len(missing) == 1 else "columns"
                problems.append(f"uses {columns_word} the table no longer has: {', '.join(missing)}")
        exists = db.fetchone("SELECT 1 FROM information_schema.triggers WHERE trigger_schema = %s "
                             "AND trigger_name = %s", (schema, name))
        db.rollback()
        if exists:
            problems.append("a trigger with this name exists; it is not replaced")
        checks.append(TriggerCheck(item.name, item.table_key, tuple(problems), item.definer))
    return checks

