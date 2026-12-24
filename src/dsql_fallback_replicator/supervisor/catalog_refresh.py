# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Re-read both catalogs and re-derive the mapping while ``run`` runs
(requirements 17-7~9, 17-11-1, 17-11-2, 17-11-4; design §5.3).

Triggers:
- every ``CATALOG_INTERVAL`` (supervisor);
- a batch with records of an unknown table or with unknown / missing columns (worker, rate
  limited to one refresh per ``min_interval``);
- the target rejecting a column or table (42703 / 42P01, MySQL 1054 / 1146): target side only,
  not rate limited, then the batch is rebuilt and applied once more.

DSQL being unreachable only warns: the cached DSQL catalog keeps decoding records (17-6).
The new mapping replaces the old reference; workers pick it up with their next batch (6-6).
A table that becomes infeasible follows ``mapping.on_infeasible``: ``fail`` stops ``run``,
``exclude-table`` stops replicating that table and says so. Seen while run runs, the stop is
exit 1 (restarted: a table reloaded with DROP and CREATE is back by then); at start, exit 2.

``known_tables`` (DSQL tables known when the cache was first stored) is kept in the cached
snapshot, so a table created in DSQL after cut over is ``unmapped-new`` rather than infeasible.

Tables an init excluded with ``--exclude-unsupported-tables`` are recorded in ``status_cache``
(``EXCLUDED_AT_INIT_KEY``). Every mapping derived from the catalogs (run, rollback, ``dfr tables``,
verify, the dry run) leaves them out, whatever ``on_infeasible`` says, until a later init finds
one replicable again and takes it off the record.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Optional

from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..logs import event
from ..mapping.derive import derive_mappings
from ..mapping.model import Classification, MappingSet, TableMapping
from ..meta import lease, run_mapping
from ..runnable import Command, dfr, joined, tables_command
from ..source.dsql_catalog import collect_dsql_catalog
from ..target import triggers
from ..target.catalog import CatalogSnapshot, TableInfo, collect_target_catalog, save_catalog
from ..target.db import TargetDb
from ..target.pool import TargetPool
from .gc import get_status

KNOWN_TABLES = "known_tables"
EXCLUDED_AT_INIT_KEY = "excluded_at_init"   # status_cache: {"accepted_at": ..., "tables": {key: reasons}}
EXCLUDED_AT_INIT = "excluded at init (--exclude-unsupported-tables)"
_MAX_LOGGED_CHANGES = 50
# Before the start action of an infeasible table found while replication is on.
RESTART_FIRST = ("Under systemd the replicator restarts in 10 seconds: a table being reloaded (DROP, then CREATE) "
                 "is usually back by then. If the replicator stops with this error again as it starts: ")


EXCLUDE_TABLES, INCLUDE_SCHEMAS = "mapping.exclude_tables", "mapping.include_schemas"
# Neither rule leaves the table out now: the configuration changed since run derived its mapping
# (status reads run's; its config_not_applied says so). One of the two did.
EITHER_RULE = "mapping.exclude_tables, include_schemas"


def exclusion_rule(name: str, exclude_tables: Iterable[str], include_schemas: Iterable[str]) -> str:
    """The rule of the configuration that leaves the DSQL table ``name`` out, as ``derive``
    applies them; ``EITHER_RULE`` when neither does."""
    schemas = set(include_schemas)
    if name in set(exclude_tables):
        return EXCLUDE_TABLES
    if schemas and name.partition(".")[0] not in schemas:
        return INCLUDE_SCHEMAS
    return EITHER_RULE


def excluded_on_purpose(names: Sequence[str], exclude_tables: Iterable[str],
                        include_schemas: Iterable[str]) -> list[str]:
    """``29 excluded on purpose (mapping.include_schemas): ecommerce_demo (29 tables)``: one line
    for each rule that left tables out, the rule that applies only (the hands-on re-test, P-10
    (1), P-12 (2)): ``mapping.exclude_tables``' with their names; ``mapping.include_schemas``' by
    schema, the rule's unit (29 names took 12 lines; the review's F5), each schema and its count
    one word to a wrap (``GLUE``: the screens' wraps unglue it); ``EITHER_RULE``'s with their
    names (the review's B4-S2: the include_schemas rule was named when it was empty)."""
    from ..cli.output import GLUE, count     # no "(s)" (STYLE rule 3, X15)

    exclude_tables, include_schemas = tuple(exclude_tables), tuple(include_schemas)
    found: dict[str, list[str]] = {}
    for name in names:
        found.setdefault(exclusion_rule(name, exclude_tables, include_schemas), []).append(name)
    lines = []
    for rule in (EXCLUDE_TABLES, INCLUDE_SCHEMAS, EITHER_RULE):
        tables = found.get(rule) or []
        if rule == INCLUDE_SCHEMAS:
            by_schema = Counter(name.partition(".")[0] for name in tables)
            listed = [f"{schema} ({count(n, 'table')})".replace(" ", GLUE) for schema, n in by_schema.items()]
        else:
            listed = tables
        if listed:
            lines.append(f"{len(tables)} excluded on purpose ({rule}): " + ", ".join(listed))
    return lines


def known_tables(dsql: CatalogSnapshot) -> list[str]:
    known = dsql.server.get(KNOWN_TABLES)
    return sorted(known) if isinstance(known, list) else sorted(dsql.tables)


def target_schemas(cfg: ReplicatorConfig, dsql: CatalogSnapshot) -> set[str]:
    included = cfg.mapping.include_schemas
    keys = {k for k in dsql.tables if not included or k.split(".", 1)[0] in included}
    return {key.split(".", 1)[0] for key in keys | set(cfg.mapping.table_overrides.values())}


def init_exclusions(db: TargetDb) -> tuple[str, ...]:
    """The DSQL tables an init excluded with ``--exclude-unsupported-tables``. Leaves the
    transaction open: the caller ends it."""
    value = get_status(db, EXCLUDED_AT_INIT_KEY)
    tables = (value or {}).get("tables")
    return tuple(sorted(tables)) if isinstance(tables, (dict, list)) else ()


def exclude_at_init(mappings: MappingSet, keys: Iterable[str]) -> MappingSet:
    """``mappings`` with the tables init excluded marked excluded, with the reason they had."""
    tables = dict(mappings.tables)
    changed = False
    for key in keys:
        mapping = tables.get(key)
        if mapping is None or mapping.classification is Classification.EXCLUDED:
            continue
        why = "; ".join(mapping.reasons)
        tables[key] = replace(mapping, classification=Classification.EXCLUDED,
                              warnings=(f"{EXCLUDED_AT_INIT}: {why}" if why else EXCLUDED_AT_INIT,))
        changed = True
    return replace(mappings, tables=tables) if changed else mappings


class InfeasibleTables(ConfigError):
    """Tables that cannot be replicated under ``mapping.on_infeasible: fail``. ``tables``: their DSQL
    keys, in the mapping's order."""

    def __init__(self, tables: Sequence[str], **kwargs: Any) -> None:
        from ..cli.output import count     # no "(s)" (STYLE rule 3, X15)

        super().__init__(f"{count(len(tables), 'table')} cannot be replicated", **kwargs)
        self.tables = tuple(tables)


def infeasible_commands(tables: Sequence[str], *, started: bool = True) -> tuple[Command, ...]:
    """See why the first table cannot be replicated (``dfr status --tables T``, S19), then leave the
    tables out at init and start replication. Before the first start init asks in a terminal
    whether the migration finished (S28), so ``started`` changes nothing: it stays for the callers
    (O4)."""
    del started
    first = (tables_command([tables[0]]),) if tables else ()
    return (*first, dfr("init", "--exclude-unsupported-tables"), dfr("start"))


# The remedy of infeasible tables, before the commands of infeasible_commands.
INFEASIBLE_ACTION = ("see why; fix the target tables or leave them out (mapping.exclude_tables, or "
                     "mapping.on_infeasible: exclude-table), or leave them out at init; then start replication")


def enforce_infeasible_policy(mappings: MappingSet, policy: str, *, already_excluded: Iterable[str] = ()
                              ) -> tuple[MappingSet, list[TableMapping]]:
    """``fail``: raise when a table is infeasible. ``exclude-table``: exclude it (17-5, 17-8).

    Returns the mapping set and the tables excluded by this call. The error is a configuration
    error, exit 2: run meets it again at every start until the tables or the configuration
    change, and counted as a crash it wrote the sentinel within a minute. The refresh while run
    runs turns it into exit 1 (``CatalogRefresher``)."""
    infeasible = list(mappings.infeasible)
    if not infeasible:
        return mappings, []
    if policy != "exclude-table":
        lines = [f"{m.source_key}: {'; '.join(m.reasons)}" for m in infeasible[:10]]
        keys = [m.source_key for m in infeasible]
        raise InfeasibleTables(keys, why="\n".join(lines), action=INFEASIBLE_ACTION,
                               commands=infeasible_commands(keys))
    skip = set(already_excluded)
    tables = dict(mappings.tables)
    newly: list[TableMapping] = []
    for mapping in infeasible:
        tables[mapping.source_key] = replace(mapping, classification=Classification.EXCLUDED,
                                             warnings=(*mapping.warnings, *[f"excluded: {r}" for r in mapping.reasons]))
        if mapping.source_key not in skip:
            newly.append(mapping)
    return replace(mappings, tables=tables), newly


def diff_catalogs(old: CatalogSnapshot, new: CatalogSnapshot, keys: Optional[Iterable[str]] = None) -> list[str]:
    """Human-readable differences, limited to ``keys`` when given."""
    wanted = set(keys) if keys is not None else set(old.tables) | set(new.tables)
    changes: list[str] = []
    for key in sorted(wanted):
        before, after = old.tables.get(key), new.tables.get(key)
        if before is None and after is None:
            continue
        if before is None:
            changes.append(f"{new.side} {key}: table added")
        elif after is None:
            changes.append(f"{new.side} {key}: table dropped")
        else:
            changes.extend(f"{new.side} {key}: {c}" for c in _table_changes(before, after))
    return changes


def _table_changes(before: TableInfo, after: TableInfo) -> list[str]:
    changes: list[str] = []
    old_cols = {c.name: c for c in before.columns}
    new_cols = {c.name: c for c in after.columns}
    for name in sorted(set(new_cols) - set(old_cols)):
        changes.append(f"column {name} added ({new_cols[name].full_type})")
    for name in sorted(set(old_cols) - set(new_cols)):
        changes.append(f"column {name} dropped")
    for name in sorted(set(old_cols) & set(new_cols)):
        a, b = old_cols[name], new_cols[name]
        if (a.full_type, a.type) != (b.full_type, b.type):
            changes.append(f"column {name} type {a.full_type} -> {b.full_type}")
        if a.nullable != b.nullable:
            changes.append(f"column {name} {'NULL' if b.nullable else 'NOT NULL'}")
        if a.default != b.default or a.generated != b.generated:
            changes.append(f"column {name} default or generation changed")
        if a.enum_labels != b.enum_labels:
            changes.append(f"column {name} labels changed")
    if before.pk != after.pk:
        changes.append(f"primary key ({', '.join(before.pk)}) -> ({', '.join(after.pk)})")
    if {(u.name, u.columns) for u in before.unique} != {(u.name, u.columns) for u in after.unique}:
        changes.append("UNIQUE constraints changed")
    return changes


@dataclass
class CatalogState:
    """The catalogs and the mapping derived from them. Replaced as a whole, never mutated."""

    dsql: CatalogSnapshot
    target: CatalogSnapshot
    mappings: MappingSet
    excluded_at_init: tuple[str, ...] = ()      # read once when run starts; a later init needs a restart


@dataclass(frozen=True)
class RefreshResult:
    ran: bool
    changes: tuple[str, ...] = ()
    dsql_error: Optional[str] = None
    excluded: tuple[str, ...] = ()
    unmapped_new: tuple[str, ...] = ()


class CatalogRefresher:
    def __init__(self, cfg: ReplicatorConfig, *, state: CatalogState, publish: Callable[[CatalogState], None],
                 open_dsql: Callable[[], TargetDb], pool: TargetPool, owner_id: str, log: logging.Logger,
                 min_interval: float = 60.0, clock: Callable[[], float] = time.monotonic) -> None:
        self.cfg = cfg
        self.state = state
        self._publish = publish
        self._open_dsql = open_dsql
        self.pool = pool
        self.owner_id = owner_id
        self.log = log
        self._min_interval = min_interval
        self._clock = clock
        self._lock = threading.Lock()
        self._last: Optional[float] = None
        self._reported_unmapped: set[str] = set()
        self.last_dsql_error: Optional[str] = None

    def refresh(self, *, reason: str, dsql: bool = True, target: bool = True, force: bool = False,
                tables: Iterable[str] = ()) -> RefreshResult:
        with self._lock:
            if not force and self._last is not None and self._clock() - self._last < self._min_interval:
                return RefreshResult(False)
            self._last = self._clock()
            return self._refresh(reason, dsql, target, sorted(tables), force)

    def _refresh(self, reason: str, dsql: bool, target: bool, tables: list[str], force: bool) -> RefreshResult:
        old = self.state
        new_dsql, dsql_error = old.dsql, None
        if dsql:
            try:
                conn = self._open_dsql()
                try:
                    fresh = collect_dsql_catalog(conn, self.cfg.source.cluster_id)
                finally:
                    conn.close()
                new_dsql = replace(fresh, server={**fresh.server, KNOWN_TABLES: known_tables(old.dsql)})
            except Exception as exc:  # noqa: BLE001 - DSQL may be down: keep decoding with the cache (17-7)
                dsql_error = getattr(exc, "what", None) or str(exc) or type(exc).__name__
                if dsql_error != self.last_dsql_error:
                    event(self.log, logging.WARNING, "DSQL catalog refresh failed; using the cached catalog",
                          error=dsql_error[:500], reason=reason)
        self.last_dsql_error = dsql_error
        new_target = old.target
        if target:
            with self.pool.connection() as db:
                new_target = collect_target_catalog(db, target_schemas(self.cfg, new_dsql))
                db.rollback()

        mapped_targets = {m.target_key for m in old.mappings.tables.values() if m.target_key}
        changes = diff_catalogs(old.dsql, new_dsql) + diff_catalogs(old.target, new_target, mapped_targets)
        if not changes and new_dsql is old.dsql and new_target is old.target:
            if force:
                # A forced refresh (a resync's request) that changed nothing: published again, so that
                # the resync sees run's answer (D42).
                with self.pool.connection() as db:
                    lease.check_for_batch(db, self.owner_id)
                    run_mapping.publish(db, old.mappings, owner=self.owner_id)
                    db.commit()
            return RefreshResult(True, dsql_error=dsql_error)

        derived = exclude_at_init(derive_mappings(new_dsql, new_target, self.cfg.mapping, self.cfg.target.engine,
                                                  known_source_tables=known_tables(new_dsql)), old.excluded_at_init)
        previously_excluded = [k for k, m in old.mappings.tables.items() if m.classification is Classification.EXCLUDED]
        try:
            mappings, excluded = enforce_infeasible_policy(derived, self.cfg.mapping.on_infeasible,
                                                           already_excluded=previously_excluded)
        except ConfigError as exc:
            # Seen while run runs, it can be a table reloaded (DROP, then CREATE): exit 1, so systemd
            # restarts run. A lasting cause meets the same check at start, which stops with exit 2.
            raise ReplicatorError(exc.what, why=exc.why, action=RESTART_FIRST + (exc.action or ""),
                                  commands=exc.commands) from None
        triggers.check_run(self.cfg.target.engine, mappings, new_target)
        for change in changes[:_MAX_LOGGED_CHANGES]:
            event(self.log, logging.WARNING, "catalog changed", change=change, reason=reason)
        if len(changes) > _MAX_LOGGED_CHANGES:
            event(self.log, logging.WARNING, "catalog changed", more=len(changes) - _MAX_LOGGED_CHANGES)
        for mapping in excluded:
            event(self.log, logging.ERROR, "table is no longer replicated: it became infeasible",
                  table=mapping.source_key, reasons=list(mapping.reasons))
        self._report_classification_changes(old.mappings, mappings)
        unmapped = sorted(k for k, m in mappings.tables.items() if m.classification is Classification.UNMAPPED_NEW)
        for key in unmapped:
            if key not in self._reported_unmapped:
                event(self.log, logging.WARNING, "table exists in DSQL but is not replicated; rollback would lose it",
                      table=key, action="create it on the target, then refresh the mapping and load the table; or "
                                        "add it to mapping.exclude_tables",
                      commands=joined((dfr("admin", "mapping", "refresh"),
                                       dfr("admin", "resync", "--tables", key))))
        self._reported_unmapped = set(unmapped)

        with self.pool.connection() as db:
            lease.check_for_batch(db, self.owner_id)
            if new_dsql is not old.dsql:
                save_catalog(db, new_dsql)
            save_catalog(db, new_target)
            run_mapping.publish(db, mappings, owner=self.owner_id)    # the mapping run adopts (D42)
            db.commit()
        self.state = CatalogState(new_dsql, new_target, mappings, old.excluded_at_init)
        self._publish(self.state)
        event(self.log, logging.INFO, "mapping re-derived", reason=reason, changes=len(changes),
              tables=len(mappings.tables), requested_for=tables[:20] or None)
        return RefreshResult(True, tuple(changes), dsql_error, tuple(m.source_key for m in excluded), tuple(unmapped))

    def _report_classification_changes(self, before: MappingSet, after: MappingSet) -> None:
        for key, mapping in sorted(after.tables.items()):
            old = before.tables.get(key)
            if old is None or old.classification is mapping.classification:
                continue
            event(self.log, logging.WARNING, "table classification changed", table=key,
                  before=old.classification.value, after=mapping.classification.value,
                  reasons=list(mapping.reasons) or None)


def counts(mappings: MappingSet) -> Mapping[str, int]:
    found = mappings.counts()
    return {"ok": found[Classification.OK], "warnings": found[Classification.OK_WITH_WARNINGS],
            "infeasible": found[Classification.INFEASIBLE], "excluded": found[Classification.EXCLUDED],
            "unmapped_new": found[Classification.UNMAPPED_NEW]}


def columns_not_replicated(mappings: MappingSet) -> dict[str, list[str]]:
    """Replicated DSQL tables with columns the target does not have and the operator did not exclude
    (``mapping.exclude_columns``): a rollback would lose their values. Typically added in DSQL after the
    cut over (an application release), so the verdict says so for as long as it lasts."""
    return {key: list(m.unreplicated_source_columns) for key, m in sorted(mappings.tables.items())
            if m.replicable and m.unreplicated_source_columns}
