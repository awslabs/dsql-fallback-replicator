# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Derive table mappings from the two catalogs (requirements 6-7, 6-9, 6-15, 17-3, 17-4; design §5.2).

Only the DSQL catalog and the target catalog are used, plus the operator's overrides.
The migration tool's primary key strategies are recognized from the catalogs alone:

- COMPOSITE_KEY: the target PK is a subset of the DSQL PK. Deletes carry the whole DSQL
  PK in ``before``, so the target PK can be extracted.
- CONVERT_TO_UUID: integer target PK against uuid DSQL PK has no exact conversion, so the
  table is infeasible.
- Excluded columns: target columns with no DSQL column keep their value (6-9).
- Generated target columns are computed by the target and never written. The DSQL column of the
  same name (or the one ``mapping.column_overrides`` names) is not "not replicated": it is listed in
  ``computed_source_columns``, with no warning, since the target computes the value (D39).
"""

from __future__ import annotations

import re

from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import datetime, timezone
from typing import Optional

from ..config.model import MappingConfig
from ..record.decode import SUPPORTED_TYPES
from ..source.dsql_catalog import CANARY_TABLE
from ..target.catalog import CatalogSnapshot, ColumnInfo, TableInfo
from .conversions import choose_conversion
from .model import Classification, ColumnMapping, Conversion, MappingSet, TableMapping


def derive_mappings(dsql: CatalogSnapshot, target: CatalogSnapshot, config: MappingConfig, engine: str, *,
                    known_source_tables: Optional[Iterable[str]] = None,
                    now: Optional[datetime] = None) -> MappingSet:
    """Classify every DSQL table.

    ``known_source_tables`` is the set of DSQL tables seen at ``init``. A table outside it
    whose target table is missing is ``UNMAPPED_NEW`` (created after cut over, 17-11-4)
    instead of ``INFEASIBLE``. Pass None at ``init``.
    """
    known = None if known_source_tables is None else frozenset(known_source_tables)
    excluded = frozenset(config.exclude_tables)
    schemas = frozenset(config.include_schemas)
    target_index = _CaseIndex(target.tables)

    mappings: dict[str, TableMapping] = {}
    for key in sorted(dsql.tables):
        source = dsql.tables[key]
        if source.name == CANARY_TABLE:
            continue  # mapped to _dfr_meta.canary by the canary task (19-8)
        if key in excluded or (schemas and source.schema not in schemas):
            mappings[key] = TableMapping(key, "", Classification.EXCLUDED,
                                         source_column_types=source.column_types)
            continue
        mappings[key] = _derive_table(source, target_index, config, engine, known)

    _reject_shared_targets(mappings)
    return MappingSet(
        engine=engine,
        tables=mappings,
        derived_at=now or datetime.now(timezone.utc),
        dsql_taken_at=dsql.taken_at,
        target_taken_at=target.taken_at,
    )


class _CaseIndex:
    """Exact lookup first, then a unique case-insensitive match (DSQL folds unquoted names)."""

    def __init__(self, items: Mapping[str, object]) -> None:
        self.items = items
        self.folded: dict[str, list[str]] = {}
        for name in items:
            self.folded.setdefault(name.lower(), []).append(name)

    def resolve(self, name: str) -> tuple[Optional[str], Optional[str]]:
        """(match, problem). ``problem`` explains an ambiguous or case-only match."""
        if name in self.items:
            return name, None
        candidates = self.folded.get(name.lower(), [])
        if len(candidates) == 1:
            return candidates[0], f"matched {name!r} to {candidates[0]!r} ignoring case"
        if len(candidates) > 1:
            return None, f"{name!r} matches several names that differ only in case: {', '.join(sorted(candidates))}"
        return None, None


def _derive_table(source: TableInfo, targets: _CaseIndex, config: MappingConfig, engine: str,
                  known: Optional[frozenset[str]]) -> TableMapping:
    reasons: list[str] = []
    warnings: list[str] = []
    wanted = config.table_overrides.get(source.key, source.key)
    target_key, problem = targets.resolve(wanted)
    if target_key is None:
        if problem:
            reasons.append(problem)
        elif known is not None and source.key not in known:
            return TableMapping(source.key, wanted, Classification.UNMAPPED_NEW,
                                reasons=(f"DSQL table {source.key} is new and target table {wanted} does not exist",),
                                source_column_types=source.column_types)
        else:
            reasons.append(f"target table {wanted} does not exist; create it or add {source.key} to "
                           "mapping.exclude_tables")
        return TableMapping(source.key, wanted, Classification.INFEASIBLE, reasons=tuple(reasons),
                            source_column_types=source.column_types)
    if problem:
        warnings.append(f"table {problem}")
    target: TableInfo = targets.items[target_key]  # type: ignore[assignment]

    if not source.pk:
        reasons.append(f"DSQL table {source.key} has no primary key; deletes cannot be applied")
    for side, info in (("DSQL", source), ("target", target)):
        odd = [n for n in (info.schema, info.name, *(c.name for c in info.columns)) if "%" in n]
        if odd:
            # Statements are built with %s placeholders; a % in a quoted name would be read as one.
            reasons.append(f"{side} name {odd[0]!r} contains %, which the database drivers read as a placeholder "
                           "marker; rename it or exclude the table")
    if not target.pk:
        reasons.append(f"target table {target.key} has no primary key")

    overrides = config.column_overrides.get(target.key, {})
    expressions = config.column_expressions.get(target.key, {})
    source_columns = {c.name: c for c in source.columns}
    source_index = _CaseIndex(source_columns)
    used_sources: set[str] = set()
    columns: list[ColumnMapping] = []
    excluded_targets: list[str] = []
    excluded_infos: list[ColumnInfo] = []
    computed: list[str] = []                       # DSQL columns a generated target column stands for
    overriding = False

    for tcol in target.columns:
        is_pk = tcol.name in target.pk
        if tcol.generated:
            if is_pk:
                reasons.append(f"target primary key column {tcol.name} is a generated column")
            else:
                matched, _ = source_index.resolve(overrides.get(tcol.name, tcol.name))
                if matched is not None:
                    computed.append(matched)
            continue  # computed by the target (6-15)
        wanted_source = overrides.get(tcol.name, tcol.name)
        source_name, col_problem = source_index.resolve(wanted_source)
        if source_name is None:
            if col_problem:
                reasons.append(f"column {tcol.name}: {col_problem}")
            elif is_pk:
                reasons.append(f"target primary key column {tcol.name} has no DSQL column")
            elif tcol.nullable or tcol.has_default:
                excluded_targets.append(tcol.name)
                excluded_infos.append(tcol)
                note = f"target column {tcol.name} has no DSQL column; existing values are kept and new rows " \
                       "get its default or NULL"
                if tcol.auto_update:
                    note += "; ON UPDATE CURRENT_TIMESTAMP sets it to the replication time"
                warnings.append(note)
            else:
                reasons.append(f"target column {tcol.name} is NOT NULL without a default and has no DSQL column")
            continue
        if col_problem:
            warnings.append(f"column {col_problem}")
        if source_name in used_sources:
            reasons.append(f"DSQL column {source_name} is mapped to more than one target column")
            continue
        used_sources.add(source_name)
        scol = source_columns[source_name]
        mapped = _map_column(scol, tcol, engine, is_pk, expressions.get(tcol.name), reasons, warnings)
        if mapped is not None:
            columns.append(mapped)
            if tcol.identity == "always":
                overriding = True

    # A DSQL column that a generated target column stands for, and no other target column takes, is
    # computed there: neither ignored nor lost (D39).
    computed_names = tuple(name for name in source_columns if name in computed and name not in used_sources)
    ignored = tuple(name for name in source_columns if name not in used_sources and name not in computed_names)
    accepted = {c.lower() for c in config.exclude_columns.get(source.key, [])}
    unreplicated = tuple(name for name in ignored if name.lower() not in accepted)
    for name in unreplicated:
        if config.on_unknown_column == "fail":
            reasons.append(f"DSQL column {name} has no target column (mapping.on_unknown_column: fail)")
        else:
            warnings.append(f"DSQL column {name} has no target column and is not replicated: its values are "
                            "lost on rollback (add it to the target, or list it in mapping.exclude_columns)")

    _check_primary_key(source, target, columns, reasons, warnings)
    for column in columns:
        if column.is_pk:
            merged = _key_merges(column.target, engine)
            if merged:
                warnings.append(
                    f"primary key column {column.name} ({column.target.collation or column.target.type}) compares "
                    f"values ignoring {merged}: DSQL keys that differ only in that become one target row, and "
                    "the last change applied wins regardless of commit time")

    strategy = "upsert"
    pk_set = set(target.pk)
    unique_names: list[str] = []
    for unique in target.unique:
        if unique.columns is None or set(unique.columns) != pk_set:
            unique_names.append(unique.name)
            what = "an expression" if unique.columns is None else ", ".join(unique.columns)
            warnings.append(f"non-primary-key UNIQUE {unique.name} ({what}): conflicts from reordered records "
                            "are held and retried")
            if engine == "aurora-mysql":
                strategy = "separate"

    if reasons:
        classification = Classification.INFEASIBLE
    elif warnings:
        classification = Classification.OK_WITH_WARNINGS
    else:
        classification = Classification.OK
    return TableMapping(
        source_key=source.key,
        target_key=target.key,
        classification=classification,
        reasons=tuple(reasons),
        warnings=tuple(warnings),
        target_schema=target.schema,
        target_table=target.name,
        columns=tuple(columns),
        pk=tuple(target.pk),
        source_column_types=source.column_types,
        excluded_target_columns=tuple(excluded_targets),
        excluded_columns=tuple(excluded_infos),
        unique_constraints=tuple(unique_names),
        ignored_source_columns=ignored,
        unreplicated_source_columns=unreplicated,
        computed_source_columns=computed_names,
        upsert_strategy=strategy,  # type: ignore[arg-type]
        overriding_system_value=overriding,
    )


def _outside_quotes(expression: str) -> str:
    """The expression without its quoted parts (quotes are balanced: the configuration checks it)."""
    return re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`(?:[^`]|``)*`", "", expression)


# A key never follows policy.lossy: resolve_lossy rejects a key column's lossy value whatever it says
# (re-test P-10 (7)). --json's per-column conversion warnings keep the conversion's own words.
LOSSY, KEY_LOSSY = "follow policy.lossy", "are rejected"
_COLUMN_NOTE = re.compile(r"column (\S+): (.+)", re.DOTALL)


def merged_notes(warnings: Iterable[str]) -> list[str]:
    """``columns created_at, updated_at: <note>``: a column's note (``column X: <note>``, as
    ``_map_column`` writes it) said once for every column it is about, where it was first; any
    other warning as it is. The screens show and count these (the hands-on re-test, P-10 (2), and
    its review, F9: ``6 warnings`` led to 4 lines); ``--json`` keeps one per column."""
    notes: dict[tuple[bool, str], list[str]] = {}
    for warning in warnings:
        found = _COLUMN_NOTE.fullmatch(warning)
        names = notes.setdefault((True, found.group(2)) if found else (False, warning), [])
        if found and found.group(1) not in names:
            names.append(found.group(1))
    return [f"{'columns' if len(names) > 1 else 'column'} {', '.join(names)}: {note}" if of_columns else note
            for (of_columns, note), names in notes.items()]


def _map_column(scol: ColumnInfo, tcol: ColumnInfo, engine: str, is_pk: bool, sql_expr: Optional[str],
                reasons: list[str], warnings: list[str]) -> Optional[ColumnMapping]:
    if scol.type not in SUPPORTED_TYPES:
        reasons.append(f"column {tcol.name}: DSQL type {scol.type} cannot be decoded")
        return None
    conversion = choose_conversion(scol, tcol, engine)
    if sql_expr is not None:
        if is_pk:
            reasons.append(f"column {tcol.name}: a primary key column cannot use mapping.column_expressions")
            return None
        if engine == "aurora-mysql" and "#" in _outside_quotes(sql_expr):
            reasons.append(f"column {tcol.name}: the expression contains #, which starts a comment in MySQL")
            return None
        if engine == "aurora-mysql" and "%s" in sql_expr.replace("{value}", ""):
            reasons.append(f"column {tcol.name}: the expression contains %s, which MySQL Connector/Python takes for "
                           "a placeholder; write it without %s (for example CONCAT('%', 's'))")
            return None
        if conversion is None:
            conversion = Conversion("raw", False)
        warnings.append(f"column {tcol.name}: written through the expression {sql_expr}")
    if conversion is None:
        reasons.append(f"column {tcol.name}: no conversion from DSQL {scol.full_type} to target {tcol.full_type}; "
                       "set mapping.column_expressions or change the target type")
        return None
    if is_pk and not conversion.exact:
        reasons.append(f"primary key column {tcol.name}: DSQL {scol.full_type} to target {tcol.full_type} is not "
                       "exact; different DSQL keys could become one target key")
        return None
    if is_pk and engine == "aurora-mysql" and tcol.type == "float":
        # MySQL compares a FLOAT with the number in a WHERE as a double: the stored single of
        # 0.33333334 is 0.3333333432674408, so DELETE ... WHERE k IN (0.33333334) matches nothing.
        # Upserts still find the row (the unique index compares singles), so the loss is silent.
        reasons.append(f"primary key column {tcol.name}: MySQL compares a FLOAT key with the value replication "
                       "sends as a double, so deletes and verify do not find most keys with a fraction (0.33333334 "
                       "is not the stored 0.3333333432674408); make the column DOUBLE")
        return None
    warnings.extend(f"column {tcol.name}: {note.replace(LOSSY, KEY_LOSSY) if is_pk else note}"
                    for note in conversion.warnings)
    return ColumnMapping(target=tcol, source_name=scol.name, source_type=scol.type, conversion=conversion,
                         is_pk=is_pk, sql_expr=sql_expr)


def _check_primary_key(source: TableInfo, target: TableInfo, columns: list[ColumnMapping],
                       reasons: list[str], warnings: list[str]) -> None:
    if not source.pk or not target.pk:
        return
    by_target = {c.name: c for c in columns}
    mapped_sources: list[str] = []
    for name in target.pk:
        mapped = by_target.get(name)
        if mapped is None:
            return  # the column loop already recorded why it is not mapped
        if mapped.source_name not in source.pk:
            reasons.append(f"target primary key column {name} maps to DSQL column {mapped.source_name}, which is "
                           f"not in the DSQL primary key ({', '.join(source.pk)}); deletes do not carry it")
            return
        mapped_sources.append(mapped.source_name)
    if set(mapped_sources) != set(source.pk):
        unique_in_dsql = any(u.columns is not None and set(u.columns) == set(mapped_sources) for u in source.unique)
        if not unique_in_dsql:
            warnings.append(
                f"target primary key ({', '.join(target.pk)}) is a subset of the DSQL primary key "
                f"({', '.join(source.pk)}) and DSQL does not enforce it as unique; DSQL rows that share it "
                "overwrite each other on the target")


def _key_merges(column: ColumnInfo, engine: str) -> Optional[str]:
    """What a target key column ignores when it compares text; None when it compares exactly.
    DSQL compares text byte for byte (C collation)."""
    if engine != "aurora-mysql":
        return "case" if column.type == "citext" else None
    collation = (column.collation or "").lower()
    if not collation or collation == "binary":
        return None
    ignored = []
    if collation.endswith("_ci"):
        ignored.append("case")
        if "_as_" not in collation:          # *_ai_ci, and the older *_ci collations
            ignored.append("accents")
    # Only the 0900 (UCA 9.0.0) collations are NO PAD; utf8mb4_bin, *_cs and older ones pad.
    if "_0900_" not in collation:
        ignored.append("trailing spaces")
    return ", ".join(ignored) or None


def _reject_shared_targets(mappings: dict[str, TableMapping]) -> None:
    by_target: dict[str, list[str]] = {}
    for key, mapping in mappings.items():
        if mapping.replicable:
            by_target.setdefault(mapping.target_key, []).append(key)
    for target_key, sources in by_target.items():
        if len(sources) < 2:
            continue
        reason = f"DSQL tables {', '.join(sorted(sources))} all map to target table {target_key}"
        for key in sources:
            old = mappings[key]
            mappings[key] = replace(old, classification=Classification.INFEASIBLE, reasons=old.reasons + (reason,))
