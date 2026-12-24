# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The command surface's registry (cli/surface.py): every leaf has a class, a short help line and
a word when it writes; the old names rewrite to the new with their one notice; the conditional
leaves classify by their options; the parser and the registry name the same leaves. Also the two
pieces of runnable.py the surface needs: ``Command.confirmed`` and ``reads_only``."""

from __future__ import annotations

import argparse
import subprocess
import sys
from typing import Any

import pytest

from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.cli.surface import ALIASES, BARE_NOUNS, LEAVES, TOOLS_VERSION, classify, rewrite
from dsql_fallback_replicator.runnable import READ_STARTS, Command, reads_only

# The leaves of the design's surface (§2.7): 14 top level, 2 of config, 14 of admin, and dfr alone.
TOP = ["status", "check", "logs", "config", "shell", "configure", "init", "start", "stop", "verify", "rollback",
       "teardown", "setup", "run"]
CONFIG = [("config", "set"), ("config", "set-password")]
ADMIN = [("admin", "resync"), ("admin", "checkpoint"), ("admin", "checkpoint", "reset"),
         ("admin", "checkpoint", "replay"), ("admin", "mapping", "refresh"), ("admin", "mapping", "export"),
         ("admin", "dlq"), ("admin", "dlq", "replay"), ("admin", "dlq", "purge"), ("admin", "state", "unfreeze"),
         ("admin", "state", "reset"), ("admin", "state", "drop"), ("admin", "transactions"),
         ("admin", "transactions", "ack")]
# Every write previews with exit 2 without a terminal: S5 gave P1's previews (teardown, resync,
# checkpoint reset, dlq replay and purge, transactions ack, state unfreeze, reset and drop) 0, which
# SSM shows as Success and an && chain passes (the benchmark review of 2026-12-09, rank 10).
PREVIEWED_EXIT = 2
ROOT = {("configure",), ("config", "set"), ("config", "set-password"), ("start",), ("stop",), ("teardown",),
        ("admin", "resync")}


def by_path(path: tuple[str, ...]) -> surface.Leaf:
    return surface.find(path)


# --------------------------------------------------------------------------- the registry

def test_the_registry_holds_the_designs_leaves() -> None:
    paths = [leaf.path for leaf in LEAVES]
    assert len(paths) == len(set(paths))
    assert set(paths) == {(), *((name,) for name in TOP), *CONFIG, *ADMIN}
    assert len(paths) == 31                         # 30 leaves and dfr alone


def test_every_leaf_has_a_class_a_short_help_and_a_word_when_it_writes() -> None:
    for leaf in LEAVES:
        assert leaf.cls in ("read-only", "write", "machine"), leaf
        assert leaf.help and "\n" not in leaf.help and len(leaf.help) <= 66, leaf.help
        assert leaf.reads, leaf
        may_write = leaf.cls != "read-only" or leaf.path == ("shell",)
        if leaf.path in (("rollback",), ("config", "set-password"), ("verify",), ("shell",)):
            # rollback asks its own words in its terminal flow (the reason, then rollback or force:
            # decision 3 of 2026-12-18; --verify compares without asking and the dry run asks
            # nothing); set-password takes the password twice; verify and shell --write ask
            # nothing since the 2026-12-18 redesign (G08, G12).
            assert leaf.word is None, leaf
        elif may_write:
            assert leaf.word in ("yes", "teardown", "purge"), leaf
        else:
            assert leaf.word is None, leaf


def test_the_words_previewed_exits_and_root() -> None:
    assert by_path(("verify",)).word is None and by_path(("verify",)).previewed_exit == PREVIEWED_EXIT
    assert by_path(("shell",)).word is None
    assert by_path(("teardown",)).word == "teardown"
    assert by_path(("start",)).word == by_path(("init",)).word == by_path(("config", "set")).word == "yes"
    # A purge deletes dead letters, which may be changes the target never got: its own word
    # (batch B's D18), replayed-only purges too.
    assert by_path(("admin", "dlq", "purge")).word == "purge"
    assert by_path(("admin", "dlq", "replay")).word == "yes"
    for leaf in LEAVES:
        if leaf.cls == "read-only":
            continue
        assert leaf.previewed_exit == PREVIEWED_EXIT, leaf
    assert {leaf.path for leaf in LEAVES if leaf.root} == ROOT


def test_which_rollback_forms_hold_the_terminal() -> None:
    """Decision 3 of 2026-12-18 (G10): the terminal's flow asks the reason and one word, --apply
    the word unless --yes or --json; the dry run asks nothing in any form, --verify included (it
    compares without asking), so a line pasted after it is no answer. verify never asks (G08)."""
    for words in (["rollback", "--dry-run"], ["rollback", "--dry-run", "--verify"],
                  ["rollback", "--dry-run", "--verify", "--yes"], ["rollback", "--dry-run", "--json"],
                  ["rollback", "--dry-run", "--verify", "--json", "--verbose"], ["rollback", "--apply", "--yes"],
                  ["rollback", "--apply", "--reason", "x", "--json"], ["verify"], ["verify", "--yes"]):
        assert not surface.holds_terminal(words), words
    for words in (["rollback"], ["rollback", "--verify"], ["rollback", "--verify", "--yes"],
                  ["rollback", "--wait", "5m"], ["rollback", "--apply", "--reason", "x"],
                  ["rollback", "--apply", "--force", "--verify", "--reason", "x"]):
        assert surface.holds_terminal(words), words


def test_the_classes() -> None:
    read_only = {(), ("status",), ("check",), ("logs",), ("config",), ("shell",), ("setup",),
                 ("admin", "checkpoint"), ("admin", "mapping", "export"), ("admin", "dlq"), ("admin", "transactions")}
    assert {leaf.path for leaf in LEAVES if leaf.cls == "read-only"} == read_only
    assert {leaf.path for leaf in LEAVES if leaf.cls == "machine"} == {("run",)}
    assert by_path(("rollback",)).cls == "write"


def test_the_tools_version() -> None:
    """3 since the 2026-12-07 hands-on test: ./dfr-run prepare, and dfr-run's fd 4 (S35); 4 since
    the review of 2026-12-08: dfr-run's values paste as shown, colored by whose they are (V1-V3);
    5 since the packed transport (benchmark rank 15): dfr-fetch asks --packed and unpacks; 6 since
    the 2026-12-18 redesign (G04): the preview, the question, the live line and the end screen,
    the steps in ~/dfr-setup/<form>.log."""
    assert TOOLS_VERSION == 6


def test_find_reads_hidden_actions_and_old_paths() -> None:
    assert by_path(("admin", "dlq", "list")).path == ("admin", "dlq")
    assert by_path(("admin", "checkpoint", "show")).path == ("admin", "checkpoint")
    assert by_path(("admin", "transactions", "show")).path == ("admin", "transactions")
    assert by_path(("config", "view")).path == ("config",)
    assert by_path(("tables",)).path == ("status",)
    assert by_path(("config", "add")).path == ("config", "set")
    assert by_path(("password", "set")).path == ("config", "set-password")
    assert by_path(("service", "disable")).path == ("stop",)
    with pytest.raises(KeyError):
        by_path(("admin", "mapping"))
    with pytest.raises(KeyError):
        by_path(("drill",))


# --------------------------------------------------------------------------- the namespace

def ns(command: str | None = None, **values: Any) -> argparse.Namespace:
    return argparse.Namespace(command=command, **values)


def test_leaf_of_reads_the_namespace() -> None:
    assert surface.leaf_of(ns()).path == ()
    assert surface.leaf_of(ns("status")).path == ("status",)
    assert surface.leaf_of(ns("config", config_action="view")).path == ("config",)
    assert surface.leaf_of(ns("config", config_action="set-password")).path == ("config", "set-password")
    assert surface.leaf_of(ns("admin", admin_group="resync")).path == ("admin", "resync")
    assert surface.leaf_of(ns("admin", admin_group="dlq", admin_action="list")).path == ("admin", "dlq")
    assert surface.leaf_of(ns("admin", admin_group="state", admin_action="drop")).path == ("admin", "state", "drop")
    # The old parser's namespaces: the same leaves.
    assert surface.leaf_of(ns("password", password_action="set")).path == ("config", "set-password")
    assert surface.leaf_of(ns("service", verb="restart")).path == ("start",)
    assert surface.leaf_of(ns("tables")).path == ("status",)


def test_classify_the_plain_forms_as_their_leaf() -> None:
    for leaf in LEAVES:
        if leaf.path in ((), ("run",)):
            continue
        words = list(leaf.path)
        values: dict[str, Any] = {}
        if words[0] == "config" and len(words) > 1:
            values["config_action"] = words[1]
        if words[0] == "admin":
            values["admin_group"] = words[1]
            if len(words) > 2:
                values["admin_action"] = words[2]
            elif words[1] in ("dlq", "checkpoint", "transactions"):
                values["admin_action"] = BARE_NOUNS[leaf.path]
        if words == ["config"]:
            values["config_action"] = "view"
        for interactive in (True, False):
            assert classify(ns(words[0], **values), interactive=interactive) == leaf.cls, leaf
    assert classify(ns(), interactive=True) == "read-only"


def test_classify_the_conditional_leaves() -> None:
    assert classify(ns("shell", write=False), interactive=True) == "read-only"
    assert classify(ns("shell", write=True), interactive=True) == "write"
    assert classify(ns("verify", pk=[]), interactive=True) == "write"
    assert classify(ns("verify", pk=["1"]), interactive=False) == "read-only"
    assert classify(ns("configure", example=True), interactive=True) == "read-only"
    assert classify(ns("configure", example=False), interactive=False) == "write"


def test_classify_run() -> None:
    plain = {"check": False, "dry_run": False, "reset_crash_limit": False}
    terminal: dict[str, str] = {}
    systemd = {"INVOCATION_ID": "0123456789abcdef"}
    assert classify(ns("run", **{**plain, "check": True}), interactive=True, environ=terminal) == "read-only"
    assert classify(ns("run", **{**plain, "check": True}), interactive=False, environ=systemd) == "read-only"
    assert classify(ns("run", **{**plain, "dry_run": True}), interactive=True, environ=terminal) == "read-only"
    assert classify(ns("run", **plain), interactive=True, environ=terminal) == "write"
    assert classify(ns("run", **plain), interactive=True, environ=systemd) == "machine"
    assert classify(ns("run", **plain), interactive=False, environ=terminal) == "machine"
    assert classify(ns("run", **{**plain, "reset_crash_limit": True}), interactive=False, environ=terminal) == "write"


def test_classify_rollback_is_write_in_every_form() -> None:
    for mode in ("rollback", "dry-run", "apply"):
        for as_json in (True, False):
            for interactive in (True, False):
                args = ns("rollback", mode=mode, as_json=as_json, verify=False)
                assert classify(args, interactive=interactive) == "write", (mode, as_json, interactive)


# --------------------------------------------------------------------------- the aliases

# §2.4, row by row: typed -> (what argparse parses, the notice).
REWRITES: list[tuple[list[str], list[str], str | None]] = [
    (["tables"], ["status", "--tables"], "note: dfr tables is now dfr status --tables"),
    (["tables", "--all"], ["status", "--tables", "--verbose"], "note: dfr tables is now dfr status --tables"),
    (["tables", "--table", "app.t"], ["status", "--tables", "app.t"], "note: dfr tables is now dfr status --tables"),
    (["tables", "--table=app.t", "--json"], ["status", "--tables", "app.t", "--json"],
     "note: dfr tables is now dfr status --tables"),
    (["activity"], ["logs", "--activity"], "note: dfr activity is now dfr logs --activity"),
    (["activity", "--last", "5", "--output"], ["logs", "--activity", "-n", "5", "--output"],
     "note: dfr activity is now dfr logs --activity"),
    (["password", "set", "DFR_TARGET_PASSWORD"], ["config", "set-password", "DFR_TARGET_PASSWORD"],
     "note: dfr password set is now dfr config set-password"),
    (["config", "check"], ["config", "view"], "note: dfr config check is now dfr config"),
    (["config", "check", "--json"], ["config", "view", "--json"], "note: dfr config check is now dfr config"),
    (["config", "check", "new.yaml"], ["config", "view", "--file", "new.yaml"],
     "note: dfr config check FILE is now dfr config --file FILE"),
    (["config", "check", "-", "--label", "/home/a/new.yaml"],
     ["config", "view", "--file", "-", "--label", "/home/a/new.yaml"],
     "note: dfr config check FILE is now dfr config --file FILE"),
    (["config", "show"], ["config", "view"], "note: dfr config show is now dfr config"),
    (["config", "show", "target.host", "--changed", "--json"], ["config", "view", "target.host", "--changed", "--json"],
     "note: dfr config show is now dfr config"),
    (["config", "add", "mapping.exclude_tables=app.audit"], ["config", "set", "mapping.exclude_tables+=app.audit"],
     "note: dfr config add KEY=ITEM is now dfr config set KEY+=ITEM"),
    (["config", "remove", "mapping.exclude_tables=app.audit", "a.b=c"],
     ["config", "set", "mapping.exclude_tables-=app.audit", "a.b-=c"],
     "note: dfr config remove KEY=ITEM is now dfr config set KEY-=ITEM"),
    (["config", "unset", "baseline.mode", "a.b"], ["config", "set", surface.IF_SET, "baseline.mode=", "a.b="],
     "note: dfr config unset KEY is now dfr config set KEY="),
    (["disable"], ["stop", "--disable"], "note: dfr disable is now dfr stop --disable"),
    (["restart"], ["start"], "note: dfr restart is now dfr start (it restarts replication if it is on)"),
    (["restart", "--yes"], ["start", "--yes"],
     "note: dfr restart is now dfr start (it restarts replication if it is on)"),
    (["admin", "dlq", "list", "--status", "all"], ["admin", "dlq", "list", "--status", "all"],
     "note: dfr admin dlq list is now dfr admin dlq"),
    (["admin", "checkpoint", "show", "--json"], ["admin", "checkpoint", "show", "--json"],
     "note: dfr admin checkpoint show is now dfr admin checkpoint"),
    (["admin", "transactions", "show"], ["admin", "transactions", "show"],
     "note: dfr admin transactions show is now dfr admin transactions"),
    (["run", "--reset-crash-limit"], ["run", "--reset-crash-limit"],
     "note: dfr start clears the restart stop itself now"),
    (["setup", "aws"], ["setup", "prepare"], "note: dfr setup aws is now dfr setup prepare"),
    (["service", "start"], ["start"], None),
    (["service", "stop"], ["stop"], None),
    (["service", "restart"], ["start"], None),
    (["service", "disable"], ["stop", "--disable"], None),
]


@pytest.mark.parametrize(("typed", "parsed", "notice"), REWRITES, ids=[" ".join(row[0]) for row in REWRITES])
def test_rewrite_maps_every_row_of_the_table(typed: list[str], parsed: list[str], notice: str | None) -> None:
    assert rewrite(typed) == (parsed, notice)


def test_every_alias_has_a_row() -> None:
    rows = {tuple(typed[:len(alias.old)]) for typed, _, _ in REWRITES for alias in ALIASES}
    assert {alias.old for alias in ALIASES} <= rows


def test_the_notices_fit_76_columns() -> None:
    for alias in ALIASES:
        if alias.old[0] == "service":
            assert alias.notice == ""               # the machine's: no notice
            continue
        assert alias.notice.startswith("note: dfr ") and len(alias.notice) <= 76, alias.notice
        assert "\n" not in alias.notice
    assert max(len(alias.notice) for alias in ALIASES) == 72
    # run --check's notice (S40) is printed by run itself, not by a rewrite.
    assert surface.RUN_CHECK_NOTICE == "note: dfr check runs this and init's checks"
    assert rewrite(["run", "--check"]) == (["run", "--check"], None)
    # setup tools, the tools-only block's words, was a machine's alias of setup --tools-only; a form
    # of its own since batch C (benchmark rank 7 (a)): no rewrite, no notice.
    assert rewrite(["setup", "tools", "--packed"]) == (["setup", "tools", "--packed"], None)
    assert not [alias for alias in ALIASES if alias.old == ("setup", "tools")]


@pytest.mark.parametrize(("typed", "parsed"), [
    (["admin", "dlq"], ["admin", "dlq", "list"]),
    (["admin", "dlq", "--table", "app.t", "--limit", "5"],
     ["admin", "dlq", "list", "--table", "app.t", "--limit", "5"]),
    (["admin", "checkpoint"], ["admin", "checkpoint", "show"]),
    (["admin", "checkpoint", "--json"], ["admin", "checkpoint", "show", "--json"]),
    (["admin", "transactions", "--status", "open"], ["admin", "transactions", "show", "--status", "open"]),
    (["config"], ["config", "view"]),
    (["config", "target.host", "source.region"], ["config", "view", "target.host", "source.region"]),
    (["config", "--changed"], ["config", "view", "--changed"]),
    (["config", "--file", "-", "--label", "/x.yaml"], ["config", "view", "--file", "-", "--label", "/x.yaml"]),
    (["--debug", "config", "--verbose"], ["--debug", "config", "view", "--verbose"]),
])
def test_a_bare_noun_gets_its_hidden_action_and_no_notice(typed: list[str], parsed: list[str]) -> None:
    assert rewrite(typed) == (parsed, None)


@pytest.mark.parametrize("typed", [
    [], ["--verbose"], ["--json"], ["status"], ["status", "--tables"], ["check", "--json"],
    ["admin", "dlq", "replay", "--all"], ["admin", "dlq", "--debug", "purge", "--id", "3"],
    ["admin", "checkpoint", "reset", "--all"], ["admin", "transactions", "ack", "--tx", "t1"],
    ["admin", "dlq", "--help"], ["config", "--help"], ["config", "set", "a.b=c"], ["config", "view", "a.b"],
    ["config", "set-password", "X"], ["run"], ["run", "--check"], ["run", "--check", "--json"],
    ["rollback", "--drill"], ["rollback", "--dry-run"], ["shell", "target", "-c", "config check"],
    ["start", "--yes"], ["stop", "--disable"], ["logs", "-f"], ["setup"], ["setup", "prepare"], ["setup", "clone"],
])
def test_the_new_words_stay_as_typed(typed: list[str]) -> None:
    assert rewrite(typed) == (typed, None)


def test_root_options_and_common_options_stay() -> None:
    assert rewrite(["--debug", "--set", "a.b=c", "tables", "--all"]) == (
        ["--debug", "--set", "a.b=c", "status", "--tables", "--verbose"], "note: dfr tables is now dfr status --tables")
    words, notice = rewrite(["config", "--set", "x.y=z", "add", "k.l=m"])
    assert words == ["config", "set", "--set", "x.y=z", "k.l+=m"] and notice is not None
    assert rewrite(["admin", "--no-color", "dlq"]) == (["admin", "--no-color", "dlq", "list"], None)
    # The preparation's old form, with the options a script may give it.
    assert rewrite(["--debug", "setup", "--set", "a.b=c", "aws"]) == (
        ["--debug", "setup", "--set", "a.b=c", "prepare"], "note: dfr setup aws is now dfr setup prepare")


def test_no_alias_maps_drill() -> None:
    for alias in ALIASES:
        assert "--drill" not in (*alias.old, *alias.new) and "drill" not in alias.notice
        assert "--drill" not in alias.words(["--dry-run", "x"])
    assert rewrite(["rollback", "--drill"]) == (["rollback", "--drill"], None)
    assert rewrite(["rollback", "--dry-run"]) == (["rollback", "--dry-run"], None)


def _leading(words: list[str]) -> tuple[str, ...]:
    path = []
    for word in words:
        if word.startswith("-"):
            break
        path.append(word)
    return tuple(path)


def test_a_rewritten_command_is_classified_as_its_new_form() -> None:
    for alias in ALIASES:
        surface.find(alias.new)                     # every new path is a leaf
    for typed, parsed, _ in REWRITES:
        alias = max((a for a in ALIASES if tuple(typed[:len(a.old)]) == a.old), key=lambda a: len(a.old))
        assert surface.find(_leading(parsed)[:len(alias.new)]) == surface.find(alias.new), typed


# --------------------------------------------------------------------------- the parser and the registry

def _parser_paths(parser: argparse.ArgumentParser, prefix: tuple[str, ...] = ()) -> set[tuple[str, ...]]:
    found: set[tuple[str, ...]] = set()
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                found |= _parser_paths(child, (*prefix, name))
            return found
    return {prefix}


def _known(path: tuple[str, ...]) -> bool:
    try:
        surface.find(path)
        return True
    except KeyError:
        return any(alias.old[:len(path)] == path for alias in ALIASES)


def test_every_parser_leaf_is_in_the_registry() -> None:
    from dsql_fallback_replicator.cli.main import build_parser

    paths = _parser_paths(build_parser())
    assert paths and all(_known(path) for path in paths), sorted(p for p in paths if not _known(p))


def test_every_registry_leaf_is_in_the_parser() -> None:
    from dsql_fallback_replicator.cli.main import build_parser

    parser = build_parser()
    paths = _parser_paths(parser)
    if ("check",) not in paths:
        pytest.skip("the parser of the new surface comes with step 1b")
    for leaf in LEAVES:
        if leaf.path == ():
            continue
        hidden = BARE_NOUNS.get(leaf.path)
        assert leaf.path in paths or (hidden and (*leaf.path, hidden) in paths), leaf.path


def test_the_module_imports_nothing_heavy() -> None:
    code = ("import sys; import dsql_fallback_replicator.cli.surface; "
            "print(sorted(m for m in sys.modules if m.startswith(('dsql_fallback_replicator', 'yaml', 'boto', "
            "'psycopg', 'mysql', 'pydantic'))))")
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "['dsql_fallback_replicator', 'dsql_fallback_replicator.cli', " \
                                    "'dsql_fallback_replicator.cli.surface']"


# --------------------------------------------------------------------------- runnable: confirmed, reads_only

def test_a_command_is_confirmed_only_when_marked() -> None:
    plain = Command("dfr admin resync --all --yes")
    marked = Command("dfr admin resync --all --yes", confirmed=True)
    assert plain.confirmed is False and marked.confirmed is True
    assert plain != marked and plain.text == marked.text
    assert marked == Command("dfr admin resync --all --yes", "host", True)
    assert Command("dfr status") == Command("dfr status", "host")
    with pytest.raises(ValueError):
        Command("dfr status", confirmed="yes")  # type: ignore[arg-type]


def test_the_read_starts() -> None:
    assert READ_STARTS == {"SELECT", "WITH", "SHOW", "EXPLAIN", "TABLE", "VALUES"}


@pytest.mark.parametrize("sql", [
    "SELECT 1", "select 1", "   SELECT 1", "\tselect now()", "WITH x AS (SELECT 1) SELECT * FROM x",
    "with x as (select 1) select * from x", "EXPLAIN SELECT 1", "explain select * from app.t",
    "EXPLAIN FORMAT=JSON SELECT 1", "EXPLAIN INSERT INTO t VALUES (1)", "SHOW x", "show transaction_read_only",
    "TABLE app.t", "VALUES (1), (2)", "(SELECT 1)", "SELECT 1; SELECT 2", "SELECT 'delete from t'",
    "SELECT \"update\" FROM t", "/* a note */ SELECT 1", "SELECT 1 -- then delete",
    "SELECT count(*) FROM pg_replication_slots WHERE NOT active",
])
def test_reads_only_passes(sql: str) -> None:
    assert reads_only(sql), sql


@pytest.mark.parametrize("sql", [
    "EXPLAIN ANALYZE SELECT 1", "explain analyze select 1", "  Explain Analyse SELECT 1",
    "EXPLAIN (ANALYZE, BUFFERS) SELECT 1", "EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1",
    "CREATE INDEX ASYNC i ON a.t (c)", "create index async i on a.t (c)", "INSERT INTO t VALUES (1)",
    "  insert into t values (1)", "UPDATE t SET a = 1", "DELETE FROM t", "DROP TABLE t", "SET x = 1",
    "BEGIN", "CALL mysql.rds_set_configuration('binlog retention hours', 24)",
    "SELECT 1; DROP TABLE t", "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
    "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "SELECT * INTO t2 FROM t", "SELECT * FROM t FOR UPDATE",
    "", "  ", ";", "SELECT 'unterminated", "SELECT 1 /* open", "-- SELECT 1",
    "SELECT * FROM t FOR SHARE", "SELECT * FROM t LOCK IN SHARE MODE", "SELECT nextval('app.s')",
    "SELECT setval('app.s', 10)", "SELECT pg_drop_replication_slot('s')", "SELECT pg_terminate_backend(42)",
])
def test_reads_only_refuses(sql: str) -> None:
    assert not reads_only(sql), sql


# Texts PostgreSQL, MySQL, psql and mysql read differently: one of them would run the DELETE (or a
# client command) the other reading hides, so none passes.
@pytest.mark.parametrize("sql", [
    "SELECT 'C:\\' ; DELETE FROM t; --'",              # MySQL: \' escapes the quote; PostgreSQL: it ends it
    "SELECT E'\\\\'; DELETE FROM t; --'",
    "SELECT $$'$$; DELETE FROM t; --'",                  # PostgreSQL's dollar quotes
    "SELECT $q$ x $q$",
    "SELECT 1 # '\n; DELETE FROM t; -- '",              # MySQL's # comment
    "SELECT 1 --'\n' ; DELETE FROM t; --'",             # --' is a comment in PostgreSQL only
    "SELECT 1--2",
    "/* /* */ ' */ ; DELETE FROM t; --'",               # PostgreSQL nests block comments
    "SELECT 1 /*! INTO OUTFILE '/tmp/x' */",            # MySQL runs /*! */
    "SELECT 1 /*M! , 2 */",
    "SELECT 'x' \\gexec",                               # psql's commands
    "SELECT 1 \\! rm -f x",
])
def test_reads_only_refuses_what_the_dialects_read_differently(sql: str) -> None:
    assert not reads_only(sql), sql


@pytest.mark.parametrize("sql", [
    "SELECT 'it''s -- not a comment'", "SELECT \"a;b\" FROM t", "SELECT `x` FROM t",
    "SELECT 1 /*+ a hint */", "SELECT '$1 and # and /* in a string'", "SELECT 1 --\n",
])
def test_reads_only_reads_what_every_dialect_reads_the_same(sql: str) -> None:
    assert reads_only(sql), sql


# --------------------------------------------------------------------------- --set and the hidden words


def test_set_is_taken_by_the_reads_and_rollback_s_dry_run() -> None:
    """A change runs with the service's configuration: only the commands that read, rollback (for
    its dry run) and run take --set; a group lists it when one of its commands takes it (the
    benchmark review of 2026-12-09, item 11)."""
    assert [leaf.path for leaf in LEAVES if leaf.takes_set and leaf.cls == "write"] == [("rollback",)]
    assert not [leaf.path for leaf in LEAVES if leaf.path[:1] == ("admin",) and leaf.cls == "write" and leaf.takes_set]
    for path in (("logs",), ("config",), ("setup",), ("init",), ("verify",), ("start",), ("teardown",)):
        assert not surface.find(path).takes_set, path
    assert surface.set_taken(("admin",)) and surface.set_taken(("admin", "dlq"))
    assert not surface.set_taken(("config",)) and not surface.set_taken(("admin", "state"))


@pytest.mark.parametrize(("words", "rewritten"), [
    (["help"], ["--help"]), (["help", "status"], ["status", "--help"]),
    (["--debug", "help", "admin", "state"], ["--debug", "admin", "state", "--help"]),
    (["version"], ["--version"]),
    # A word that names no command is a topic of the guides or the runbook (other35, cli.topics).
    (["help", "Create the clone"], ["--topic", "Create the clone"]),
    (["help", "Create", "the", "clone"], ["--topic", "Create the clone"]),
    (["--no-color", "help", "no_clone"], ["--no-color", "--topic", "no_clone"]),
    (["help", "m", "--no-color", "--set", "a=b"], ["--no-color", "--set", "a=b", "--topic", "m"]),
    (["help", "admin", "--help"], ["admin", "--help", "--help"]),
    (["help", "stauts"], ["--topic", "stauts"]),
])
def test_help_and_version_are_hidden_words(words: list[str], rewritten: list[str]) -> None:
    assert rewrite(words) == (rewritten, None)
