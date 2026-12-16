# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr status --tables`` shows what the operator must know or do (D34, the user's D-A; S19).

In the hands-on the full listing of every table hid the one table that needed a look. By default
the screen is the summary line and the tables that need a look: those that cannot be replicated,
the new DSQL tables the target does not have, the DSQL columns it does not have, and the warnings
that call for a change, each with its commands. Tables left out on purpose are not among them.
``--verbose`` lists every table, ``--tables T1,T2`` those (``dfr tables``, ``--all`` and
``--table T`` are the old names). Every line fits 76 columns (S27); every command it prints is a
person's, in the new names, without ``--yes`` (S4).
"""

from __future__ import annotations

import io
import json
from datetime import datetime, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.cli import admin_mapping
from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping
from dsql_fallback_replicator.supervisor.catalog_refresh import EXCLUDED_AT_INIT
from dsql_fallback_replicator.target.catalog import CatalogSnapshot

from .runnable_checks import problems, rendered_problems

NOW = datetime(2026, 12, 1, 5, tzinfo=timezone.utc)
DSQL = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={})
MERGES = ("primary key column code (utf8mb4_0900_ai_ci) compares values ignoring case and accents: DSQL keys that "
          "differ only in that become one target row, and the last change applied wins regardless of commit time")


def mappings(*tables: TableMapping) -> MappingSet:
    return MappingSet("aurora-mysql", {t.source_key: t for t in tables}, NOW, NOW, NOW)


EVERY = mappings(
    TableMapping("app.orders", "app.orders", Classification.OK),
    TableMapping("app.items", "app.items", Classification.OK_WITH_WARNINGS,
                 warnings=("non-primary-key UNIQUE uq_sku (sku): conflicts from reordered records are held and "
                           "retried",)),
    TableMapping("app.audit", "app.audit", Classification.EXCLUDED, warnings=(f"{EXCLUDED_AT_INIT}: no key",)),
    TableMapping("app.logs", "app.logs", Classification.EXCLUDED),
    TableMapping("app.bad", "app.bad", Classification.INFEASIBLE, reasons=("target table app.bad has no primary key",)),
    TableMapping("app.new", "app.new", Classification.UNMAPPED_NEW,
                 reasons=("DSQL table app.new is new and target table app.new does not exist",)),
    TableMapping("app.users", "app.users", Classification.OK_WITH_WARNINGS, unreplicated_source_columns=("nickname",),
                 warnings=("DSQL column nickname has no target column and is not replicated",)),
    TableMapping("app.codes", "app.codes", Classification.OK_WITH_WARNINGS, warnings=(MERGES,)),
)


def show(monkeypatch: pytest.MonkeyPatch, found: MappingSet, cfg: Any = None, **options: Any) -> str:
    monkeypatch.setattr(admin_mapping, "_load", lambda cfg, services: (DSQL, None, found))
    out = io.StringIO()
    arguments: dict[str, Any] = {"table": None, "now": NOW, **options}
    assert admin_mapping.run_show(cfg, None, out=out, **arguments) == 0  # type: ignore[arg-type]
    return out.getvalue()


def mapping_cfg(*, exclude_tables: tuple[str, ...] = (), include_schemas: tuple[str, ...] = ()) -> Any:
    """The configuration's mapping rules, which the tables left out on purpose are told by."""
    from types import SimpleNamespace

    return SimpleNamespace(mapping=SimpleNamespace(exclude_tables=list(exclude_tables),
                                                   include_schemas=list(include_schemas)),
                           target=SimpleNamespace(existing=None))


def test_the_default_lists_only_the_tables_that_need_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    text = show(monkeypatch, EVERY)
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # Each command of a remedy that asks (a SQL session, a question) is the last line of its block, so
    # the next one goes under then: [host]: (the asking-last rule, after R-A of the 2026-12-08 batch).
    assert text.splitlines() == [
        "tables: 4 of 8 need a look; DSQL catalog cached 05:00 UTC (0s ago)",
        "  1 ok · 3 with warnings · 1 infeasible · 2 excluded (1 at init) · 1 new",
        "  ✗ app.bad    cannot be replicated: target table app.bad has no primary key",
        "               [infeasible]",
        "               → to replicate it, fix the target table, then refresh",
        "                 the mapping:",
        "    dfr shell target --write",
        "               then: [host] read both catalogs again:",
        "    dfr admin mapping refresh",
        "               → or leave it out on purpose:",
        "    dfr config set mapping.exclude_tables+=app.bad",
        "  ! app.codes  primary key column code (utf8mb4_0900_ai_ci) compares values",
        "               ignoring case and accents: DSQL keys that differ only in that",
        "               become one target row, and the last change applied wins",
        "               regardless of commit time",
        "               → change the target's key to compare as DSQL's does, then",
        "                 refresh the mapping:",
        "    dfr shell target --write",
        "               then: [host] read both catalogs again:",
        "    dfr admin mapping refresh",
        "  ! app.new    a new DSQL table the target does not have (app.new): a",
        "               rollback loses its rows [unmapped_new]",
        "               → to keep its rows, create it on the target, then map and",
        "                 copy it:",
        "    dfr shell target --write",
        "               then: [host] read both catalogs again:",
        "    dfr admin mapping refresh",
        "               then: [host] load it from DSQL:",
        "    dfr admin resync --tables app.new",
        "               → or leave it out on purpose:",
        "    dfr config set mapping.exclude_tables+=app.new",
        "  ! app.users  nickname: a DSQL column the target does not have; a rollback",
        "               loses its values [columns_not_replicated]",
        "               → to keep its values, add it on the target, then map and",
        "                 copy the table:",
        "    dfr shell target --write",
        "               then: [host] read both catalogs again:",
        "    dfr admin mapping refresh",
        "               then: [host] load it from DSQL:",
        "    dfr admin resync --tables app.users",
        "               → or leave it out on purpose:",
        "    dfr config set mapping.exclude_columns.app.users+=nickname",
        "More: dfr status --tables --verbose (8 tables)"]


def test_tables_left_out_on_purpose_and_harmless_warnings_need_no_look(monkeypatch: pytest.MonkeyPatch) -> None:
    text = show(monkeypatch, EVERY)
    for quiet in ("app.orders", "app.items", "app.audit", "app.logs"):
        assert quiet not in text, quiet


def test_with_nothing_to_look_at_it_is_the_summary_and_the_way_to_see_every_table(
        monkeypatch: pytest.MonkeyPatch) -> None:
    quiet = mappings(TableMapping("app.orders", "app.orders", Classification.OK),
                     TableMapping("app.logs", "app.logs", Classification.EXCLUDED))
    assert show(monkeypatch, quiet).splitlines() == [
        "tables: none needs a look; DSQL catalog cached 05:00 UTC (0s ago)",
        "  1 ok · 0 with warnings · 0 infeasible · 1 excluded · 0 new",
        "More: dfr status --tables --verbose (2 tables)"]


def test_the_catalog_time_has_its_date_on_another_day_and_the_counts_wrap_between_two(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """S12: the answer first, the time as status gives it; a count is never cut in two."""
    from datetime import timedelta

    one = mappings(TableMapping("app.bad", "app.bad", Classification.INFEASIBLE, reasons=("no key",)))
    lines = show(monkeypatch, one, now=NOW + timedelta(days=2, hours=3)).splitlines()
    assert lines[:3] == ["tables: 1 of 1 needs a look; DSQL catalog cached",
                         "  2026-12-01 05:00 UTC (2d 3h ago)",
                         "  0 ok · 0 with warnings · 1 infeasible · 0 excluded · 0 new"]
    counts = admin_mapping.summary_lines(EVERY, DSQL, [], NOW)[1:]
    assert all(line.startswith("  ") and not line.rstrip().endswith((" 1", " 2", " 3")) for line in counts)


def test_all_lists_every_table_as_it_maps(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each table under its state in the summary line's words, the target only when its name
    differs; the one the configuration leaves out is its rule's line, at the end (the hands-on
    re-test, P-10 (1), (5))."""
    text = show(monkeypatch, EVERY, mapping_cfg(exclude_tables=("app.logs",)), every=True)
    for key, mapping in EVERY.tables.items():
        if key == "app.logs":
            continue
        arrow = f" → {mapping.target_key}" if mapping.target_key != key else ""
        assert f"{key}{arrow}  {admin_mapping._WORDS[mapping.classification]}" in text.splitlines()
    assert f"  warning     {EXCLUDED_AT_INIT}: no key" in text          # the tables excluded at init, explained
    # A table with warnings only, which the default leaves out: table_warnings' command leads here (P-9).
    assert "  warning     non-primary-key UNIQUE uq_sku (sku): conflicts from reordered" in text.splitlines()
    assert text.splitlines()[-1] == "1 excluded on purpose (mapping.exclude_tables): app.logs"
    assert not any(line.startswith("app.logs") for line in text.splitlines())
    assert "More:" not in text and "→ to keep" not in text and "[" not in text


def test_one_table_is_that_table_only(monkeypatch: pytest.MonkeyPatch) -> None:
    text = show(monkeypatch, EVERY, tables="app.bad")
    assert text.splitlines()[2:] == ["", "app.bad  infeasible", "  reason      target table app.bad has no primary key"]
    assert show(monkeypatch, EVERY, table="app.bad") == text           # the library's own name for one
    with pytest.raises(Exception, match="is not a DSQL table of this mapping") as unknown:
        show(monkeypatch, EVERY, tables="app.nope")
    assert [c.text for c in unknown.value.commands] == ["dfr status --tables --verbose"]  # type: ignore[attr-defined]
    assert problems(unknown.value.commands, tolerate=()) == []  # type: ignore[attr-defined]


def test_t1_t2_are_those_tables_in_the_order_given(monkeypatch: pytest.MonkeyPatch) -> None:
    """S19: dfr status --tables T1,T2 shows those, by their DSQL or their target name, each once."""
    text = show(monkeypatch, EVERY, tables="app.new, app.bad,app.new")
    heads = [line for line in text.splitlines() if line and not line.startswith((" ", "tables:", "More:"))]
    assert heads == ["app.new  new", "app.bad  infeasible"]
    assert "More:" not in text and rendered_problems(text, strict_width=True, tolerate=()) == []
    renamed = mappings(TableMapping("app.orders", "shop.orders", Classification.OK))
    assert "app.orders → shop.orders  ok" in show(monkeypatch, renamed, tables="shop.orders")
    document = json.loads(show(monkeypatch, EVERY, tables="app.bad,app.new", as_json=True))
    assert [t["table"] for t in document["tables"]] == ["app.bad", "app.new"]
    # Every unknown name is named at once.
    with pytest.raises(Exception, match="app.nope, app.gone are not DSQL tables of this mapping"):
        show(monkeypatch, EVERY, tables="app.bad,app.nope,app.gone")


def test_every_table_says_each_thing_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hands-on re-test, P-10: 29 tables excluded by mapping.include_schemas took a block each,
    the key read ``target (id) · DSQL PK (id)``, each column ``(int, exact)`` beside a warning that
    called it narrower, and one note took a line per column. Now each rule that left tables out
    is one line naming them (the rule that applies), a table excluded at init keeps its block and
    its reason, a key the same on both sides is said once, and a shared note once."""
    from dsql_fallback_replicator.config.model import MappingConfig
    from dsql_fallback_replicator.mapping.derive import derive_mappings
    from dsql_fallback_replicator.supervisor.catalog_refresh import exclude_at_init
    from dsql_fallback_replicator.target.catalog import ColumnInfo, TableInfo

    def column(name: str, at: int, kind: str, **more: Any) -> ColumnInfo:
        return ColumnInfo(name, at, kind, kind, False, **more)

    dsql_tables = [TableInfo("shop", "orders", (column("id", 1, "int8"),
                                                *(column(c, n, "timestamp", datetime_precision=6)
                                                  for n, c in ((2, "created_at"), (3, "updated_at")))), ("id",)),
                   *(TableInfo(schema, name, (column("id", 1, "int8"),), ("id",))
                     for schema, name in (("shop", "logs"), ("shop", "gone"), ("other", "t0"), ("other", "t1")))]
    orders = TableInfo("shop", "orders", (column("id", 1, "int"),
                                          *(column(c, n, "datetime", datetime_precision=0)
                                            for n, c in ((2, "created_at"), (3, "updated_at")))), ("id",))
    dsql = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={t.key: t for t in dsql_tables})
    target = CatalogSnapshot(side="target", engine="aurora-mysql", taken_at=NOW, tables={orders.key: orders})
    found = exclude_at_init(derive_mappings(dsql, target, MappingConfig(include_schemas=["shop"],
                                                                        exclude_tables=["shop.logs"]),
                                            "aurora-mysql", known_source_tables=list(dsql.tables)), ["shop.gone"])
    monkeypatch.setattr(admin_mapping, "_load", lambda cfg, services: (dsql, None, found))
    out = io.StringIO()
    cfg = mapping_cfg(exclude_tables=("shop.logs",), include_schemas=("shop",))
    assert admin_mapping.run_show(cfg, None, out=out, every=True, now=NOW) == 0  # type: ignore[arg-type]
    text = out.getvalue()
    lines = text.splitlines()
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # include_schemas leaves out schemas: they are named with their count, not every table (F5).
    assert lines[-2:] == ["1 excluded on purpose (mapping.exclude_tables): shop.logs",
                          "2 excluded on purpose (mapping.include_schemas): other (2 tables)"]
    # A table named on its own keeps its block, its rule after its state (the review's F7).
    out = io.StringIO()
    admin_mapping.run_show(cfg, None, out=out, tables="other.t0,shop.logs", now=NOW)  # type: ignore[arg-type]
    assert [line for line in out.getvalue().splitlines() if line.startswith(("other.", "shop."))] == [
        "other.t0  excluded (mapping.include_schemas)", "shop.logs  excluded (mapping.exclude_tables)"]
    assert "shop.gone  excluded" in lines                              # excluded at init: its block says why
    assert any(line.startswith(f"  warning     {EXCLUDED_AT_INIT}") for line in lines)
    block = lines[lines.index("shop.orders  with warnings"):]
    assert block[1:5] == ["  row key     id",
                          "  columns     id          int8 → int",
                          "              created_at  timestamp → datetime",
                          "              updated_at  timestamp → datetime"]
    assert lines.count("  row key     id") == 1
    assert "  warning     column id: target int is narrower than DSQL int8; values out" in block
    assert sum(1 for line in block if line.startswith("  warning     columns created_at, updated_at: ")) == 2
    assert "column created_at" not in text and "column updated_at" not in text
    assert ", exact)" not in text and ", lossy)" not in text
    # The screen only: --json keeps one warning per column, and the conversion's kind.
    out = io.StringIO()
    admin_mapping.run_show(cfg, None, out=out, as_json=True, tables="shop.orders", now=NOW)  # type: ignore[arg-type]
    [table] = json.loads(out.getvalue())["tables"]
    assert sum(1 for w in table["warnings"] if w.startswith("column created_at: ")) == 2
    assert table["columns"][0]["conversion"] and table["target_key"] == table["dsql_pk"] == ["id"]


def test_each_rule_that_left_tables_out_is_one_line_and_names_only_the_rule_that_applies() -> None:
    """The review's B4-S2 and F5: mapping.exclude_tables' tables by name; include_schemas' by
    schema, with how many; a table neither leaves out now (the configuration changed since run
    derived its mapping) under both, as status said before, never a rule that does not apply."""
    from dsql_fallback_replicator.supervisor.catalog_refresh import excluded_on_purpose, exclusion_rule

    from dsql_fallback_replicator.cli.output import unglued

    names = ["a.x", "a.y", "b.z", "keep.t", "keep.u"]
    assert [unglued(line) for line in excluded_on_purpose(names, ["keep.t"], ["keep"])] == [
        "1 excluded on purpose (mapping.exclude_tables): keep.t",
        "3 excluded on purpose (mapping.include_schemas): a (2 tables), b (1 table)",
        "1 excluded on purpose (mapping.exclude_tables, include_schemas): keep.u"]
    assert excluded_on_purpose(["a.x"], [], []) == ["1 excluded on purpose (mapping.exclude_tables, include_schemas): a.x"]
    assert excluded_on_purpose([], ["a.x"], ["a"]) == []
    assert [exclusion_rule(n, ["a.x"], ["b"]) for n in ("a.x", "a.y", "b.y")] == [
        "mapping.exclude_tables", "mapping.include_schemas", "mapping.exclude_tables, include_schemas"]


def test_a_key_that_differs_is_said_for_each_side() -> None:
    from dsql_fallback_replicator.target.catalog import ColumnInfo, TableInfo

    source = TableInfo("app", "lines", (ColumnInfo("tenant", 1, "int8", "int8", False),
                                        ColumnInfo("id", 2, "int8", "int8", False)), ("tenant", "id"))
    dsql = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={source.key: source})
    lines = admin_mapping._table_lines(TableMapping("app.lines", "app.lines", Classification.OK, pk=("id",)), dsql)
    assert lines[:2] == ["app.lines  ok", "  row key     target (id) · DSQL PK (tenant, id)"]
    alone = admin_mapping._table_lines(TableMapping("app.x", "app.x", Classification.OK, pk=("id",)), dsql)
    assert alone[1] == "  row key     target (id) · DSQL PK (?)"          # no DSQL table: not "the same"


def test_every_table_fits_the_screen(monkeypatch: pytest.MonkeyPatch) -> None:
    """--verbose's lines too, the long warnings and reasons wrapped under their text (S27)."""
    text = show(monkeypatch, EVERY, every=True)
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    assert "  warning     primary key column code (utf8mb4_0900_ai_ci) compares values" in text.splitlines()


def test_the_json_names_the_tables_that_need_a_look_and_keeps_every_table(monkeypatch: pytest.MonkeyPatch) -> None:
    document = json.loads(show(monkeypatch, EVERY, as_json=True))
    assert document["needs_a_look"] == ["app.bad", "app.codes", "app.new", "app.users"]
    assert len(document["tables"]) == 8 and document["counts"]["unmapped_new"] == 1


def test_every_command_it_prints_runs_as_printed() -> None:
    """In the new names (S7), and a person's: without --yes (S4). Strict: no tolerance lines."""
    commands = [c for item in admin_mapping.look_items(EVERY) for _, block in item.remedies for c in block]
    assert commands and problems(commands, tolerate=()) == []
    assert not any("--yes" in c.text or " config add " in c.text for c in commands)


def test_many_columns_are_counted_not_dropped() -> None:
    columns = tuple(f"c{i:02}" for i in range(12))
    [item] = admin_mapping.look_items(mappings(TableMapping("app.wide", "app.wide", Classification.OK_WITH_WARNINGS,
                                                            unreplicated_source_columns=columns)))
    assert item.detail.startswith("c00, c01, c02, c03, c04, c05, c06, c07, c08, c09 … 2 more: DSQL columns")
    [(note, (exclude,))] = item.alternatives
    assert note == "or leave them out on purpose"
    assert exclude.text == "dfr config set " + " ".join(f"mapping.exclude_columns.app.wide+={c}" for c in columns)


def test_the_export_s_header_has_the_date_of_a_mapping_derived_today(monkeypatch: pytest.MonkeyPatch) -> None:
    """The exported file is kept and read later: its header has the date even for a mapping
    derived today, which a screen gives as the time alone (the 2026-12-07 output review)."""
    import copy

    from dsql_fallback_replicator.config.model import ReplicatorConfig

    from .conftest import _MINIMAL

    today = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    found = MappingSet("aurora-mysql", dict(EVERY.tables), today, today, today)
    monkeypatch.setattr(admin_mapping, "_load", lambda cfg, services: (DSQL, None, found))
    out = io.StringIO()
    cfg = ReplicatorConfig.model_validate(copy.deepcopy(_MINIMAL))
    assert admin_mapping.run_export(cfg, None, config_label="config.yaml", out=out) == 0  # type: ignore[arg-type]
    assert out.getvalue().splitlines()[1] == (f"# at {today:%Y-%m-%d %H:%M} UTC. Replace the mapping: section of "
                                              "the")


def test_the_handler_passes_the_table_and_all(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli import commands
    from dsql_fallback_replicator.cli.main import parse_args

    import types

    from dsql_fallback_replicator import services

    seen: list[dict[str, Any]] = []
    cfg = types.SimpleNamespace(target=types.SimpleNamespace(credentials=types.SimpleNamespace(username="u")))
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: cfg)
    monkeypatch.setattr(services, "default_services", lambda cfg: None)
    monkeypatch.setattr(admin_mapping, "run_show", lambda cfg, services, **kw: seen.append(kw) or 0)
    # dfr tables is dfr status --tables now (S19), the old name an alias.
    for argv in (["c.yaml", "tables"], ["c.yaml", "tables", "--all"], ["c.yaml", "tables", "--table", "app.t"],
                 ["c.yaml", "status", "--tables", "app.t", "--verbose"]):
        args = parse_args(argv)
        args.handler(args)
    assert [(kw["tables"], kw["every"]) for kw in seen] == [(None, False), (None, True), ("app.t", False),
                                                           ("app.t", True)]
