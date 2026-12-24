# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``status --tables | admin mapping refresh | admin mapping export`` (requirements 17-10~12, 17-11-4).

- ``show`` (``dfr status --tables``, S19; ``dfr tables`` its old name): the mapping derived from
  the cached DSQL catalog and the live target catalog, as the replicator would derive it, infeasible
  tables included. By default the summary and the tables that need a look, each with its
  commands; ``--verbose`` every table, ``--tables T1,T2`` those (D34). It only reads.
- ``refresh``: read the DSQL catalog now, show what changed, ask (``Type yes to cache them and
  apply the new mapping``, §7.5), then store both catalogs. The set of tables known at the first
  init is kept (17-11-4). It also asks the replicator to refresh its mapping
  (``meta/run_mapping.py``): its status job does, within a minute (D42). ``--yes`` (and an
  in-process caller, ``GO``) asks nothing; without a terminal and without ``--yes`` it shows
  what would change and exits 2 (S5).
- ``export``: the mapping as ``mapping:`` configuration (17-12), every table pinned explicitly,
  so a later catalog change cannot silently re-route a table. Every ``mapping`` setting is in it
  (include_schemas and exclude_columns as configured), so replacing the section with it keeps
  what was excluded.

All three leave out the tables init excluded (``--exclude-unsupported-tables``), as the replicator
does.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timezone
from collections.abc import Sequence
from typing import Any, Optional, TextIO

import yaml

from .. import __version__, activity
from ..config.model import MappingConfig, ReplicatorConfig
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.derive import derive_mappings, merged_notes
from ..mapping.model import Classification, MappingSet, TableMapping
from ..meta import lease, run_mapping, schema
from ..runnable import Command, config_add, config_set, dfr, init_command, tables_command
from ..services import Services
from ..source.dsql_catalog import collect_dsql_catalog
from ..supervisor.catalog_refresh import (EXCLUDED_AT_INIT, KNOWN_TABLES, counts, diff_catalogs, exclude_at_init,
                                          excluded_on_purpose, exclusion_rule, init_exclusions, known_tables,
                                          target_schemas)
from ..target.catalog import CatalogSnapshot, collect_target_catalog, load_catalog, save_catalog
from ..target.db import TargetDb
from . import prompt, surface
from .output import GLUE, Check, count, listed, next_block, prose_lines, state_line, when
from .prompt import GO, Gate, confirm_question
from .report import Fact, Report, print_report, render_json, render_text


# The next: of the default status --tables screen when it lists only some tables (or none).
EVERY_TABLE_LABEL = "see every table"

# A frozen target's closing sentence: nothing to start (V2-10 a). No guide citation on a screen
# (the 2026-12-18 redesign, conventions §9 Rule 50); the document's next.note keeps it.
_FROZEN_CLOSING = "nothing to start while replication is frozen by rollback"


def _derive(cfg: ReplicatorConfig, dsql: CatalogSnapshot, target: CatalogSnapshot,
            excluded: tuple[str, ...] = ()) -> MappingSet:
    return exclude_at_init(derive_mappings(dsql, target, cfg.mapping, cfg.target.engine,
                                           known_source_tables=known_tables(dsql)), excluded)


def _cached(cfg: ReplicatorConfig, db: TargetDb) -> CatalogSnapshot:
    schema.require_current(db)
    dsql = load_catalog(db, "dsql")
    db.rollback()
    if dsql is None:
        raise ReplicatorError("the DSQL catalog cache is empty", action="init fills it",
                              commands=(dfr("init"),))
    return dsql


def _load(cfg: ReplicatorConfig, services: Services) -> tuple[CatalogSnapshot, CatalogSnapshot, MappingSet]:
    db = services.open_target(cfg)
    try:
        dsql = _cached(cfg, db)
        target = collect_target_catalog(db, target_schemas(cfg, dsql))
        excluded = init_exclusions(db)
        db.rollback()
    finally:
        db.close()
    return dsql, target, _derive(cfg, dsql, target, excluded)


# --------------------------------------------------------------------------- show (17-10)


def table_json(mapping: TableMapping, dsql: CatalogSnapshot) -> dict[str, Any]:
    source = dsql.tables.get(mapping.source_key)
    return {
        "table": mapping.source_key, "target": mapping.target_key or None,
        "classification": mapping.classification.value,
        "target_key": list(mapping.pk), "dsql_pk": list(source.pk) if source else None,
        "columns": [{"target": c.name, "dsql": c.source_name, "dsql_type": c.source_type,
                     "target_type": c.target.full_type, "conversion": c.conversion.kind, "exact": c.conversion.exact,
                     "key": c.is_pk, "warnings": list(c.conversion.warnings), "expression": c.sql_expr}
                    for c in mapping.columns],
        "target_only_columns": list(mapping.excluded_target_columns),
        "ignored_dsql_columns": list(mapping.ignored_source_columns),
        "unique_constraints": list(mapping.unique_constraints), "upsert_strategy": mapping.upsert_strategy,
        "warnings": list(mapping.warnings), "reasons": list(mapping.reasons),
    }


# The screen's width (S27).
WIDTH = 76


def _named(table: Optional[str], tables: Optional[str]) -> list[str]:
    """The tables asked for: ``tables`` (``T1,T2``) and ``table`` (one), each once, in order."""
    names = [name.strip() for name in (tables or "").split(",") if name.strip()] + ([table] if table else [])
    return list(dict.fromkeys(names))


def _on_purpose(mapping: TableMapping) -> bool:
    """Left out by the configuration (``mapping.exclude_tables``, ``include_schemas``): excluded
    with no warning and no reason. One excluded at init or by ``on_infeasible`` has one."""
    return mapping.classification is Classification.EXCLUDED and not mapping.warnings and not mapping.reasons


def run_show(cfg: ReplicatorConfig, services: Services, *, table: Optional[str] = None, out: TextIO,
             as_json: bool = False, every: bool = False, tables: Optional[str] = None,
             now: Optional[datetime] = None, color: bool = False) -> int:
    """``dfr status --tables``: by default the summary and the tables that need a look, each with
    its commands (D34); ``every`` (``--verbose``): every table as it maps, those the
    configuration leaves out one line per rule; ``tables`` (``T1,T2``) or ``table``: those, by
    their DSQL or target name. A name the mapping does not have is refused, naming the command
    that lists every table. ``now``: the time the summary's catalog time is told from (the
    clock). ``color``: the checks' marks and commands painted."""
    named = _named(table, tables)
    dsql, _, mappings = _load(cfg, services)
    chosen: list[TableMapping] = []
    unknown: list[str] = []
    for name in named:
        found = [m for k, m in sorted(mappings.tables.items()) if k == name or m.target_key == name]
        if not found:
            unknown.append(name)
        chosen += [m for m in found if m not in chosen]
    if unknown:
        many = len(unknown) > 1
        raise ReplicatorError(f"{', '.join(unknown)} {'are not DSQL tables' if many else 'is not a DSQL table'} of "
                              "this mapping", action="these are the tables of this mapping",
                              commands=(tables_command(every=True),))
    if not named:
        chosen = [m for _, m in sorted(mappings.tables.items())]
    looks = look_items(mappings, getattr(getattr(cfg, "target", None), "existing", None))
    if as_json:
        out.write(json.dumps({"schema_version": 1, "derived_at": mappings.derived_at.isoformat(),
                              "dsql_catalog_at": dsql.taken_at.isoformat(), "counts": dict(counts(mappings)),
                              "needs_a_look": sorted({c.label for c in looks}),
                              "tables": [table_json(m, dsql) for m in chosen]}, indent=2) + "\n")
        return ExitCode.OK
    lines = summary_lines(mappings, dsql, looks, now or datetime.now(timezone.utc))
    if named or every:
        # Every table: one left out on purpose has nothing to show but its rule, so the rules come
        # last, one line each, as status --verbose's (the hands-on re-test, P-10 (1)). A named one
        # keeps its block, its rule after its state (the review's F7); so do the tables excluded at
        # init or by on_infeasible: theirs says why.
        section = getattr(cfg, "mapping", None)         # the fixtures' cfg may be None
        exclude = tuple(getattr(section, "exclude_tables", None) or ())
        schemas = tuple(getattr(section, "include_schemas", None) or ())
        configured = [] if named else [m.source_key for m in chosen if _on_purpose(m)]
        for mapping in chosen:
            if mapping.source_key not in configured:
                why = exclusion_rule(mapping.source_key, exclude, schemas) if _on_purpose(mapping) else ""
                lines += [""] + _table_lines(mapping, dsql, rule=why)
        rules = excluded_on_purpose(configured, exclude, schemas)
        if rules:
            lines.append("")
            for text in rules:
                lines += prose_lines(text, indent=0, hang=2, width=WIDTH)
    else:
        if looks:
            report = Report(command="status --tables", config="", checks=looks, verdict="", verbose_option=False)
            lines += render_text(report, title=False, more=False, width=WIDTH, color=color).splitlines()[1:]
        if len({c.label for c in looks}) < len(mappings.tables):
            # The list is cut: the way to every table is the screen's one next:, not a dim More:
            # line (the 2026-12-18 redesign, foundation rule 3). Every table is its --verbose.
            lines += ["", *next_block(EVERY_TABLE_LABEL, tables_command(every=True), where="host", color=color,
                                      width=WIDTH)]
    out.write("\n".join(lines) + "\n")
    return ExitCode.OK


def summary_lines(mappings: MappingSet, dsql: CatalogSnapshot, looks: Sequence[Check], now: datetime) -> list[str]:
    """The answer first, how many tables need a look and how old the cached DSQL catalog is; then
    the counts at indent 2, in the words of status --verbose's Tables row, wrapped only between
    two of them (the 2026-12-07 output review, finding S12)."""
    found = counts(mappings)
    at_init = sum(1 for m in mappings.tables.values() if m.classification is Classification.EXCLUDED
                  and m.warnings and m.warnings[0].startswith(EXCLUDED_AT_INIT))
    looked = len({check.label for check in looks})
    verdict = (f"{looked} of {len(mappings.tables)} {'needs' if looked == 1 else 'need'} a look" if looked
               else "none needs a look")
    parts = [f"{found['ok']} ok", f"{found['warnings']} with warnings", f"{found['infeasible']} infeasible",
             f"{found['excluded']} excluded" + (f" ({at_init} at init)" if at_init else ""),
             f"{found['unmapped_new']} new"]
    return [*prose_lines(f"tables: {verdict}; DSQL catalog cached "
                         f"{when(dsql.taken_at, now).replace(' ', GLUE)}", indent=0, hang=2,
                         width=WIDTH),
            *prose_lines(" · ".join(part.replace(" ", GLUE) for part in parts), indent=2, hang=2, width=WIDTH)]


# Warnings of a replicated table that call for a change on the target: its key merges DSQL keys.
_KEY_WARNINGS = ("compares values ignoring", "is a subset of the DSQL primary key")


def _keep(key: str, existing: Optional[str] = None) -> tuple[Command, ...]:
    """Create what is missing on the target, map it and copy the table; the other remedy leaves it
    out on purpose (``_left_out``). Each asks in a terminal (S4). On a database others use
    (``existing``) its owner makes the change: no write shell on it (NC-40, F-03)."""
    return ((() if existing else (dfr("shell", "target", "--write"),))
            + (dfr("admin", "mapping", "refresh"), dfr("admin", "resync", "--tables", key)))


def _fix(existing: Optional[str]) -> tuple[Command, ...]:
    """Change the target, then refresh the mapping: on a database others use its owner changes it."""
    return (() if existing else (dfr("shell", "target", "--write"),)) + (dfr("admin", "mapping", "refresh"),)


def _owner_does(existing: Optional[str], ours: str, theirs: str) -> str:
    """A remedy that changes the target's schema: the operator's (``ours``), or on a database
    others use its owner's (``theirs``, with ``{id}`` for its name; STYLE rule 46)."""
    return theirs.format(id=existing) if existing else ours


def _left_out(exclude: Command, *, many: bool = False) -> tuple[tuple[Optional[str], tuple[Command, ...]], ...]:
    """The second remedy, a → block of its own: each block's commands go together, where one note
    pointed into a single list by position (the 2026-12-07 output review, finding S13)."""
    return ((f"or leave {'them' if many else 'it'} out on purpose", (exclude,)),)


def _exclude_columns(key: str, columns: Sequence[str]) -> Command:
    """``dfr config set mapping.exclude_columns.<table>+=<column> …``: the columns left out on
    purpose, one assignment each."""
    return config_set(*(f"mapping.exclude_columns.{key}+={column}" for column in columns))


def look_items(mappings: MappingSet, existing: Optional[str] = None) -> list[Check]:
    """The tables that need a look, each with what to run (D34): those that cannot be replicated,
    the new DSQL tables the target does not have, the DSQL columns it does not have, and the
    warnings that call for a change. Tables left out on purpose (excluded, at init too) are not
    among them. ``existing`` (target.existing): the changes on the target are its owner's."""
    items: list[Check] = []
    for key, m in sorted(mappings.tables.items()):
        exclude_table = config_add("mapping.exclude_tables", key)
        if m.classification is Classification.INFEASIBLE:
            items.append(Check("fail", key, "cannot be replicated: " + "; ".join(m.reasons),
                               _owner_does(existing, "to replicate it, fix the target table, then refresh the mapping",
                                           "to replicate it, {id}'s owner fixes the table on {id}; then refresh the "
                                           "mapping"),
                               _fix(existing), code="infeasible", alternatives=_left_out(exclude_table)))
        elif m.classification is Classification.UNMAPPED_NEW:
            # status's code for the same condition (S13); init's checklist and the refresh keep theirs.
            items.append(Check("warn", key, f"a new DSQL table the target does not have ({m.target_key}): a rollback "
                               "loses its rows",
                               _owner_does(existing, "to keep its rows, create it on the target, then map and copy it",
                                           "to keep its rows, {id}'s owner creates it on {id}; then map and copy it"),
                               _keep(key, existing), code="unmapped_new", alternatives=_left_out(exclude_table)))
        elif m.replicable:
            columns = m.unreplicated_source_columns
            if columns:
                many = len(columns) > 1
                them = "them" if many else "it"
                items.append(Check("warn", key, f"{listed(list(columns), 10)}: "
                                   f"{'DSQL columns' if many else 'a DSQL column'} the target does not have; a "
                                   f"rollback loses {'their' if many else 'its'} values",
                                   _owner_does(existing, f"to keep {'their' if many else 'its'} values, add {them} on "
                                               "the target, then map and copy the table",
                                               f"to keep {'their' if many else 'its'} values, {{id}}'s owner adds "
                                               f"{them} on {{id}}; then map and copy the table"),
                                   _keep(key, existing), code="columns_not_replicated",
                                   alternatives=_left_out(_exclude_columns(key, columns), many=many)))
            for warning in m.warnings:
                if any(words in warning for words in _KEY_WARNINGS):
                    items.append(Check("warn", key, warning,
                                       _owner_does(existing, "change the target's key to compare as DSQL's does, "
                                                   "then refresh the mapping",
                                                   "{id}'s owner changes the key on {id} to compare as DSQL's does; "
                                                   "then refresh the mapping"),
                                       _fix(existing)))
    return items


# A table's state in the summary line's words (`1 ok · 0 with warnings · …`), not its document's
# `[ok-with-warnings]` (the hands-on re-test, P-10 (5)).
_WORDS = {Classification.OK: "ok", Classification.OK_WITH_WARNINGS: "with warnings",
          Classification.INFEASIBLE: "infeasible", Classification.EXCLUDED: "excluded",
          Classification.UNMAPPED_NEW: "new"}


def _table_lines(mapping: TableMapping, dsql: CatalogSnapshot, *, rule: str = "") -> list[str]:
    """A table as it maps, each thing said once (the hands-on re-test, P-10 (2)(5)(6)): the target
    after ``→`` only when its name differs, the row key once when both sides have the same, a
    column's types without the conversion's kind (``--json`` keeps it), a note several columns
    share on one line (``derive.merged_notes``). ``rule``: the configuration's rule that leaves
    it out, after its state (``excluded (mapping.include_schemas)``)."""
    same = not mapping.target_key or mapping.target_key == mapping.source_key
    arrow = "" if same else f" → {mapping.target_key}"
    word = _WORDS.get(mapping.classification, mapping.classification.value)
    lines = prose_lines(f"{mapping.source_key}{arrow}  {word}" + (f" ({rule})" if rule else ""), indent=0, hang=2,
                        width=WIDTH)
    source = dsql.tables.get(mapping.source_key)
    if mapping.replicable:
        if source is not None and tuple(source.pk) == tuple(mapping.pk):
            lines.append(f"  row key     {', '.join(mapping.pk)}")
        else:
            dsql_pk = ", ".join(source.pk) if source else "?"
            lines.append(f"  row key     target ({', '.join(mapping.pk)}) · DSQL PK ({dsql_pk})")
        width = max((len(c.name) for c in mapping.columns), default=0)
        for i, c in enumerate(mapping.columns):
            renamed = f" ← {c.source_name}" if c.source_name != c.name else ""
            lines += prose_lines(f"{c.source_type} → {c.target.full_type}{renamed}", indent=0,
                                 hang=min(14 + width + 2, 40), width=WIDTH,
                                 lead=f"  {'columns' if i == 0 else '':<11} {c.name:<{width}}  ")
        if mapping.excluded_target_columns:
            lines += _field("target-only", f"{', '.join(mapping.excluded_target_columns)} (kept; new rows get the "
                                           "default)")
        if mapping.ignored_source_columns:
            lines += _field("not copied", f"{', '.join(mapping.ignored_source_columns)} (DSQL columns without a "
                                          "target column)")
    for w in merged_notes(mapping.warnings):
        lines += _field("warning", w)
    for r in mapping.reasons:
        lines += _field("reason", r)
    return lines


def _field(label: str, text: str) -> list[str]:
    """``  warning     <text>``, wrapped at the screen's width under its text."""
    return prose_lines(text, indent=0, hang=14, width=WIDTH, lead=f"  {label:<11} ")


# --------------------------------------------------------------------------- refresh (17-11)


def _refresh_ask(frozen: bool) -> prompt.Ask:
    """The question of a refresh (§7.5). On a frozen target the replicator is not asked (D42,
    D95)."""
    # The question one line of at most 70 cells with its colon (conventions §4).
    offer = "cache them" if frozen else "cache them and apply the new mapping"
    return prompt.Ask("yes", confirm_question("yes", offer), (dfr("admin", "mapping", "refresh", "--yes"),),
                      again=(dfr("admin", "mapping", "refresh"),))


def _moved(before: Optional[MappingSet], after: MappingSet) -> list[dict[str, Any]]:
    """The tables whose classification the refresh changes (a new table's ``before`` is None)."""
    moved = []
    for key, mapping in sorted(after.tables.items()):
        old = before.tables.get(key) if before else None
        if old is None or old.classification is not mapping.classification:
            moved.append({"table": key, "before": old.classification.value if old else None,
                          "after": mapping.classification.value})
    return moved


def run_refresh(cfg: ReplicatorConfig, services: Services, *, out: TextIO, as_json: bool = False,
                verbose: bool = False, gate: Gate = GO) -> int:
    """Read both catalogs, show what changed, then (``gate``) store them and ask the replicator to
    adopt the mapping (D42). ``GO`` (``--yes``, in-process callers): no question. A terminal: the
    preview and ``Type yes …``; declined: nothing written, exit 0. Without one (or with ``--json``,
    which is never asked): the preview, nothing written, exit 2 (S5)."""
    db = services.open_target(cfg, admin=True)
    requested: Optional[datetime] = None
    if gate.out is None:
        gate = replace(gate, out=out)       # the preview and the question go where the screen goes
    try:
        cached = _cached(cfg, db)
        state = lease.read_state(db)
        frozen = state.frozen_at is not None
        db.rollback()
        dsql_conn = services.open_dsql(cfg)
        try:
            fresh = collect_dsql_catalog(dsql_conn, cfg.source.cluster_id)
        finally:
            dsql_conn.close()
        if cached.server.get("cluster_id") not in (None, cfg.source.cluster_id):
            raise ReplicatorError("the cached DSQL catalog belongs to another cluster",
                                  action="check the configuration; to switch clusters, forget this state store and "
                                         "run init again", commands=(dfr("admin", "state", "reset"),
                                                                     init_command()))
        dsql = replace(fresh, server={**fresh.server, KNOWN_TABLES: known_tables(cached)})
        old_target = load_catalog(db, "target")
        target = collect_target_catalog(db, target_schemas(cfg, dsql))
        excluded = init_exclusions(db)
        db.rollback()
        before = _derive(cfg, cached, old_target, excluded) if old_target is not None else None
        after = _derive(cfg, dsql, target, excluded)
        mapped = {m.target_key for m in after.tables.values() if m.target_key}
        changes = diff_catalogs(cached, dsql) + (diff_catalogs(old_target, target, mapped) if old_target else [])
        moved = _moved(before, after)
        if gate.mode != "go":
            preview = refresh_report(changes, moved, after, frozen=frozen, running=state.held,
                                     existing=cfg.target.existing,
                                     config=_config_label(cfg), preview=True)
            ask = _refresh_ask(frozen)
            if as_json:
                flagged = tuple(replace(command, confirmed=True) for command in ask.with_flag)
                document = render_json(replace(preview, verdict=f"{prompt.DRY_RUN}; {preview.verdict_line}",
                                               next_note=prompt.confirmed_note(ask), next=flagged,
                                               exit_code=_previewed()))
                document.update({"schema_version": 1, "changes": changes, "classification_changes": moved,
                                 "counts": dict(counts(after)), "previewed": True, "refresh_requested_at": None})
                out.write(json.dumps(document, indent=2) + "\n")
                return _previewed()
            outcome = prompt.through(gate, preview, ask, verbose=verbose)
            if outcome == "declined":
                activity.note("declined at the prompt")
                return ExitCode.OK
            if outcome == "previewed":
                return _previewed()
            # A rollback may have frozen the target while the question waited: the replicator is not
            # asked then.
            state = lease.read_state(db)
            frozen = state.frozen_at is not None
            db.rollback()
        save_catalog(db, dsql)
        save_catalog(db, target)
        db.commit()
        if not frozen:
            # The replicator's status job answers it with a forced refresh, within a minute (D42).
            requested = run_mapping.request_refresh(db, by=activity.who())
    finally:
        db.close()
    report = refresh_report(changes, moved, after, frozen=frozen, running=state.held, config=_config_label(cfg),
                            existing=cfg.target.existing)
    if as_json:
        document = render_json(report)
        document.update({"schema_version": 1, "changes": changes, "classification_changes": moved,
                         "counts": dict(counts(after)),
                         "refresh_requested_at": requested.isoformat() if requested else None})
        out.write(json.dumps(document, indent=2) + "\n")
        return ExitCode.OK
    print_report(report, out, verbose=verbose, color=gate.color, title=verbose and bool(report.config), width=WIDTH)
    return ExitCode.OK


def _previewed() -> int:
    """The refresh's exit without a terminal and without --yes (S5): it acted without a question
    before this change."""
    return surface.find(("admin", "mapping", "refresh")).previewed_exit


def _config_label(cfg: ReplicatorConfig) -> str:
    """The configuration's file, for the --verbose title, when this process loaded ``cfg`` from one."""
    from ..config import last_loaded

    loaded = last_loaded()
    return str(loaded.path) if loaded is not None and loaded.config is cfg else ""


# Catalog changes listed in the --verbose item at most; --json has every one.
LISTED_CHANGES = 100


def refresh_report(changes: list[str], moved: list[dict[str, Any]], after: MappingSet, *, frozen: bool,
                   running: bool = False, config: str = "", preview: bool = False,
                   existing: Optional[str] = None) -> Report:
    """The verdict says how many tables changed and when the replicator takes the new mapping; each
    table whose classification changed is an item with what to run (C21, D108, D34). On a frozen
    target nothing is to be replicated: no command (D95). ``preview``: before the catalogs are
    stored (the question's screen): the verdict says what the refresh would do. ``existing``
    (target.existing): a change of the target's tables is its owner's."""
    checks: list[Check] = []
    for change in moved:
        key, was, now = change["table"], change["before"] or "new", change["after"]
        mapping = after.tables[key]
        exclude_table = config_add("mapping.exclude_tables", key)
        # The default screen (the 2026-12-18 skeleton): each table one row (``short``), and next:
        # the first step of the first one (``step``); the full rendering keeps each remedy.
        if mapping.replicable and (change["before"] is None or not Classification(change["before"]).replicable):
            commands = (dfr("admin", "resync", "--tables", key), dfr("verify", "--tables", key))
            checks.append(Check("warn", key, f"{was} → {now}: its rows written before now are not on the target",
                                None if frozen else "copy them, then check them", () if frozen else commands,
                                short=f"{key}: its rows written before now are not on the target",
                                step=None if frozen else ("copy them", commands[:1])))
        elif mapping.classification is Classification.INFEASIBLE:
            checks.append(Check("fail", key, f"{was} → {now}: " + "; ".join(mapping.reasons),
                                None if frozen else _owner_does(
                                    existing, "to replicate it, fix the target table, then refresh again",
                                    "to replicate it, {id}'s owner fixes the table on {id}; then refresh again"),
                                () if frozen else _fix(existing),
                                alternatives=() if frozen else _left_out(exclude_table),
                                short=f"{key} cannot be replicated",
                                step=None if frozen else (
                                    _owner_does(existing, "to replicate it, fix the target table",
                                                "once {id}'s owner fixes the table, refresh the mapping"),
                                    _fix(existing)[:1])))
        elif mapping.classification is Classification.UNMAPPED_NEW:
            checks.append(Check("warn", key, f"{was} → {now}: a new DSQL table the target does not have; a rollback "
                                "loses its rows",
                                None if frozen else _owner_does(
                                    existing, "to keep its rows, create it on the target, then map and copy it",
                                    "to keep its rows, {id}'s owner creates it on {id}; then map and copy it"),
                                () if frozen else _keep(key, existing),
                                alternatives=() if frozen else _left_out(exclude_table),
                                short=f"{key} is new in DSQL, not on the target: a rollback loses its rows",
                                step=None if frozen else (
                                    _owner_does(existing, "to keep its rows, create it on the target",
                                                "once {id}'s owner creates it, map it"),
                                    _keep(key, existing)[:1])))
        else:
            checks.append(Check("info", key, f"{was} → {now}", verbose=True))
    listed_new = {c.label for c in checks}
    new = sorted(m.source_key for m in after.tables.values()
                 if m.classification is Classification.UNMAPPED_NEW and m.source_key not in listed_new)
    if new:
        many = len(new) > 1
        checks.append(Check("warn", "not replicated",
                            f"{listed(new, 10)}: {'new DSQL tables' if many else 'a new DSQL table'} the target does "
                            f"not have; a rollback loses {'their' if many else 'its'} rows",
                            None if frozen else "these are the tables that need a look, each with what to run",
                            () if frozen else (tables_command(),), code="new_tables",
                            short=(f"{len(new)} new DSQL tables are not on the target: a rollback loses their rows"
                                   if many else f"{new[0]} is new in DSQL, not on the target: a rollback loses its "
                                                "rows"),
                            step=None if frozen else ("see the tables that need a look", (tables_command(),))))
    if changes:
        shown = changes[:LISTED_CHANGES]
        rest = len(changes) - len(shown)
        checks.append(Check("info", "catalogs", "\n".join([count(len(changes), "change"), *shown]
                                                          + ([f"… {rest} more (in the JSON)"] if rest else [])),
                            verbose=True))
    found = counts(after)
    facts = [Fact("mapping", f"{found['ok']} ok · {found['warnings']} with warnings · {found['infeasible']} cannot "
                  f"be replicated · {found['excluded']} excluded · {found['unmapped_new']} new")]
    # A table changed: its classification did (a column added on both sides changes only the catalogs).
    lead = "mapping refresh would cache the catalogs: " if preview else "mapping refresh: "
    if moved:
        said = count(len(moved), "table changed", "tables changed")
    elif changes:
        said = f"{count(len(changes), 'catalog change')}; the same tables are replicated"
    else:
        said = "nothing changed since they were cached" if preview else "nothing changed"
    verdict = lead + said
    next_note: Optional[str] = None
    closing: Optional[str] = None
    if frozen:
        # A resync is refused on a frozen target, and replication is not to start (D95): nothing to
        # run, so a closing sentence and no next: (V2-10 a); the document's next.note is as it was.
        next_note = ("nothing to start: replication is frozen by rollback (runbook, Returning to DSQL after a "
                     "rollback)")
        closing = _FROZEN_CLOSING
    when_run = ""
    if not frozen and (moved or changes):
        if preview:
            when_run = "; the replicator would take the new mapping within a minute" if running else \
                "; the replicator reads it when it starts"
        else:
            when_run = ("; the replicator takes the new mapping within a minute" if running
                        else "; the replicator reads it when it starts")
    verdict += when_run
    # After the refresh, line 1 is a lead with no command name (the 2026-12-18 redesign; the verdict
    # stays the JSON's); a preview keeps its verdict, which says what it would do.
    state = None if preview else state_line("done", [said + when_run, said], record=False)
    return Report(command="admin mapping refresh", config=config, checks=checks, facts=facts, verdict=verdict,
                  next_note=next_note, data={"classification_changes": moved}, closing=closing, state=state)


# --------------------------------------------------------------------------- export (17-12)


# Derived from the catalogs, table by table; every other mapping setting is written as configured.
EXPORT_DERIVED = ("table_overrides", "column_overrides", "column_expressions", "exclude_tables")


def export_document(cfg: ReplicatorConfig, mappings: MappingSet) -> dict[str, Any]:
    """The ``mapping:`` section that pins ``mappings``: every MappingConfig field, in the model's
    order, so a setting added later is not left out (a left-out exclude_columns made every excluded
    column a column a rollback loses again). Tables include_schemas leaves out stay out of
    exclude_tables: include_schemas, written as it is, keeps excluding them and the tables a
    schema gets later."""
    tables: dict[str, str] = {}
    columns: dict[str, dict[str, str]] = {}
    expressions: dict[str, dict[str, str]] = {}
    for key, mapping in sorted(mappings.tables.items()):
        if not mapping.replicable:
            continue
        tables[key] = mapping.target_key
        renamed = {c.name: c.source_name for c in mapping.columns if c.source_name != c.name}
        if renamed:
            columns[mapping.target_key] = renamed
        exprs = {c.name: c.sql_expr for c in mapping.columns if c.sql_expr}
        if exprs:
            expressions[mapping.target_key] = exprs    # type: ignore[assignment]
    schemas = set(cfg.mapping.include_schemas)
    excluded = sorted(k for k, m in mappings.tables.items() if m.classification is Classification.EXCLUDED
                      and (not schemas or k.split(".", 1)[0] in schemas))
    derived: dict[str, Any] = {"table_overrides": tables, "column_overrides": columns,
                               "column_expressions": expressions, "exclude_tables": excluded}
    configured = cfg.mapping.model_dump(mode="json")
    return {"mapping": {name: derived[name] if name in derived else configured[name]
                        for name in MappingConfig.model_fields}}


def run_export(cfg: ReplicatorConfig, services: Services, *, config_label: str, out: TextIO) -> int:
    """The mapping as a configuration's mapping: section. The file is kept and read later, so its
    header always has the date (not ``output.when``'s "today" form, STYLE rule 4 being about a
    screen read now), and no ISO time (the 2026-12-07 output review)."""
    _, _, mappings = _load(cfg, services)
    lines = [f"# dsql-fallback-replicator {__version__}: mapping derived for {config_label}",
             f"# at {mappings.derived_at.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC. Replace the mapping: section "
             "of the",
             "# configuration with this to pin every table; then edit what should differ. include_schemas and",
             "# exclude_columns are as configured; exclude_tables also names the tables init excluded.",
             yaml.safe_dump(export_document(cfg, mappings), sort_keys=False, allow_unicode=True).rstrip()]
    pending = [m for m in mappings.tables.values()
               if m.classification in (Classification.INFEASIBLE, Classification.UNMAPPED_NEW)]
    if pending:
        lines.append("# Not replicated now. To leave one out on purpose, add it to exclude_tables:")
        lines += [f"#   - {m.source_key}    # {m.classification.value}: {'; '.join(m.reasons)[:200]}" for m in pending]
    out.write("\n".join(lines) + "\n")
    return ExitCode.OK
