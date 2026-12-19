# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""A command that asks is the last line of its copy block (the asking-last rule).

A question (``Type teardown``, ``yes``, ``y/N``), a password, a pager (less, ``dfr logs``), an
editor, a SQL session or a command that runs until Ctrl-C reads the terminal: pasted with lines
after it into a shell that reads a paste line by line (no bracketed paste: macOS's /bin/bash 3.2,
bash before 5.1), it takes them as its answer or its keys; with bracketed paste (zsh, bash 5.1
and later) they run after it whatever it was answered. The first such fix was dfr-fetch's less
and its run line (401de2e); teardown's kept triggers had the drop's question before the take-down.

What asks is derived from the code: ``cli.surface.holds_terminal`` from the registry's classes
and words and the options that change them (checked here against the parser), and
``runnable.asks`` for a shell line (other programs). The rule holds where the blocks are made:
``output.steps`` cuts the host's (every ``command_lines``, every item), ``setup_cmd._blk``
refuses an admin shell script's block that would break it and ``_steps`` cuts them. The conftest's
sweep (``asking_guard``) checks every block the tests make dfr print, the scripts', dfr-fetch's,
dfr-run's and install.sh's included."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import output, setup_cmd, surface
from dsql_fallback_replicator.cli.output import Check, command_lines, steps
from dsql_fallback_replicator.runnable import BINARY, Command, asks, rebuild_after_stream_replaced_commands

from . import asking_guard

ASKS = [
    # dfr: a write asks its word without --yes.
    "dfr start", "dfr init", "dfr stop", "dfr admin resync --all", "dfr config set target.port=5432",
    "dfr admin checkpoint reset --all --to oldest --accept-stream-replaced", "dfr teardown",
    # a password, the questions; a session; a pager; a redraw or a follow until Ctrl-C.
    "dfr config set-password DFR_TARGET_PASSWORD", "dfr configure", "dfr shell target",
    "dfr shell target --write", "dfr logs", "dfr logs --since '2026-12-01 10:00:00 UTC'",
    "dfr logs -f --no-pager", "dfr status --watch",
    # the conditional leaves
    "dfr rollback", "dfr rollback --apply --verify", "dfr run", "dfr run --reset-crash-limit",
    # rollback --apply asks the word rollback in a terminal (rank 9 of the 2026-12-09 CLI benchmark)
    'dfr rollback --apply --reason "DSQL incident"', 'dfr rollback --apply --force --reason "<why you roll back>"',
    # a rehearsal's form: the program and its configuration file; sudo; inside an if.
    f"{BINARY} /etc/dsql-fallback-replicator/config.d/r.yaml configure",
    f"sudo {BINARY} /etc/dsql-fallback-replicator/r.yaml config set a=b",
    "if true; then dfr start; fi",
    # other programs
    "less ~/dfr-setup/dfr-clone.sh", "sudoedit /etc/dsql-fallback-replicator/config.d/90-local.yaml",
    "sudo -e /etc/x.yaml", "sudo visudo -f /etc/sudoers.d/dfr-operators", "sudo systemctl cat dsql-fallback-replicator", "systemctl edit x",
    "journalctl -u dsql-fallback-replicator", "journalctl -u x -f --no-pager", "psql -h db -U dfr",
    "mysql -h db", "aws ssm start-session --target i-0123456789abcdef0",
    "aws iam list-role-policies --role-name r --region ap-northeast-2", "aws ec2 describe-instances",
    # the AWS CLI pages whatever it prints: a mutating call's answer (the DBCluster) too
    "aws rds modify-db-cluster --db-cluster-identifier c --no-deletion-protection", "aws sts get-caller-identity",
    "aws logs tail /aws/x --follow --no-cli-pager", "aws configure",
    "./dfr-run stream", "cd ~/dfr-setup && ./dfr-run clone-rehearsal --local", "bash dfr-teardown.sh",
    "read -rs PW", "top", "tail -f /var/log/x", "tail -F x | grep y", "passwd",
    "git clone https://github.com/x/y.git ~/dfr", "git log",
    # behind a wrapper; exec runs it in the shell's place
    "nohup dfr start", "exec dfr start", "command dfr start", "timeout 60 dfr start", "timeout -k 5 60 less f",
    "nice -n 10 dfr init", "sudo -u dfr env A=1 dfr start",
    # a placeholder is a word to fill in, not standard input from a file
    "dfr admin checkpoint replay --table schema.table --since <ISO time>", "dfr admin transactions ack --tx <id>",
    "dfr admin resync --tables <tables>", 'dfr rollback --reason "<why you roll back>"',
    # a comment after it changes nothing
    "dfr start   # do it now", "dfr start # if it stopped; then look",
]

READS_ONLY = [
    "dfr", "dfr status", "dfr status --tables", "dfr check", "dfr config", "dfr admin dlq",
    "dfr start --yes", "dfr init --yes", "dfr admin state reset --yes", "dfr logs --no-pager",
    "dfr logs | tail -n 20", "dfr logs > out.txt", "dfr logs --activity", "dfr verify --pk 1 --tables app.a",
    # verify only compares and records each table's result: it asks nothing (G08, decision 2)
    "dfr verify", "dfr verify --tables app.a", "dfr verify --yes",
    "dfr rollback --dry-run", "dfr rollback --apply --yes", "dfr rollback --apply --verify --yes",
    "dfr rollback --apply --json", "dfr run --check", "dfr run --dry-run",
    "dfr run --reset-crash-limit --yes", "dfr shell target -c 'SELECT 1'", "dfr shell dsql -f q.sql",
    "dfr shell target --write --yes -c 'DROP TABLE x'", "dfr shell target --write -c 'SELECT 1'",  # G12: no question
    "dfr configure --example", "dfr start --help",
    "dfr --version", "dfr no-such-command", "./dfr-run stream --yes", "aws sts get-caller-identity --no-cli-pager",
    "aws iam list-role-policies --role-name r --no-cli-pager", "aws ec2 describe-instances | jq .",
    "aws rds modify-db-cluster --db-cluster-identifier c --no-deletion-protection --no-cli-pager",
    "AWS_PAGER= aws iam list-roles", "aws ssm wait command-executed --command-id c --instance-id i",
    "C=$(aws ssm send-command --document-name AWS-RunShellScript)", "aws configure set region x",
    "systemctl cat x --no-pager", "sudo systemctl stop x", "systemctl status x > s.txt",
    "journalctl -u x --no-pager", "psql -h db -c 'SELECT 1'", "mysql -h db -e 'SELECT 1'",
    "psql -h db < q.sql", "cat </dev/null > x", "diff <(a) <(b)", "TEARDOWN=yes bash dfr-teardown.sh",
    "PW=$(less f)", "echo less", "tail -n 20 /var/log/x", "git --no-pager log", "git log | head",
    "GIT_TERMINAL_PROMPT=0 git clone https://github.com/x/y.git", "sudo dnf install -y git",
    "cd ~/dfr-setup", "timeout 5 bash -c '</dev/tcp/db/3306' && echo reachable || echo unreachable",
    "nohup dfr status", "# dfr start, once it is fixed", "echo done # less is more",
]


@pytest.mark.parametrize("text", ASKS)
def test_a_command_that_reads_the_terminal_asks(text: str) -> None:
    assert asks(Command(text)), text


@pytest.mark.parametrize("text", READS_ONLY)
def test_a_command_that_does_not_read_the_terminal_does_not_ask(text: str) -> None:
    assert not asks(Command(text)), text


def test_a_confirmed_command_asks_only_for_what_its_flag_does_not_cover() -> None:
    """Command.confirmed carries --yes in its text: it does not ask; a SQL session still does."""
    assert not asks(Command("dfr start --yes", confirmed=True))
    assert asks(Command("dfr shell target --write --yes", confirmed=True))


# --------------------------------------------------------------------------- the registry and the parser


def _parser_leaves(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()) -> Iterator[
        tuple[tuple[str, ...], frozenset[str]]]:
    """Each command path of the parser and the options it takes."""
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from _parser_leaves(child, (*path, name))
            return
    yield path, frozenset(option for action in parser._actions for option in action.option_strings)


def _leaves() -> list[tuple[tuple[str, ...], frozenset[str], surface.Leaf]]:
    from dsql_fallback_replicator.cli.main import build_parser

    found = []
    for path, options in _parser_leaves(build_parser()):
        leaf, _, _ = surface._leaf_words(list(path))
        assert leaf is not None, path
        found.append((path, options, leaf))
    return found


# The leaves that ask whatever --yes says, or that read the terminal without being a write: a
# session (shell), a pager (logs), the service in the foreground (run), the terminal's own rollback.
_ASK_WITH_YES = {("config", "set-password"), ("configure",), ("logs",), ("rollback",), ("run",), ("shell",)}
# The leaves that take --yes and ask nothing either way: verify (G08, decision 2) keeps the flag
# for the scripts that pass it.
_YES_CHANGES_NOTHING = {("verify",)}


def test_every_command_that_takes_yes_asks_without_it_and_is_quiet_with_it() -> None:
    """--yes confirms a question: a command whose parser takes it asks without it (holds_terminal
    knows it), and with it asks nothing more, but where something else reads the terminal."""
    taking = [(path, leaf) for path, options, leaf in _leaves() if "--yes" in options]
    assert taking
    for path, leaf in taking:
        if leaf.path in _YES_CHANGES_NOTHING:
            assert not surface.holds_terminal(list(path)) and not surface.holds_terminal([*path, "--yes"]), path
            continue
        assert surface.holds_terminal(list(path)), path
        assert leaf.cls in ("write", "machine") or leaf.path == ("shell",), path
        assert surface.holds_terminal([*path, "--yes"]) is (leaf.path in _ASK_WITH_YES), path


def test_a_write_without_yes_is_one_that_always_asks() -> None:
    """A write whose parser takes no --yes cannot be confirmed in its line: it is one of the
    leaves holds_terminal says ask whatever is given (the password, configure's questions)."""
    for path, options, leaf in _leaves():
        if leaf.cls == "write" and "--yes" not in options:
            assert leaf.path in _ASK_WITH_YES and surface.holds_terminal([*path, "--yes"]), path


def test_a_leaf_with_a_word_asks_and_every_read_only_leaf_that_asks_is_named() -> None:
    """The registry's word is what a terminal types before it writes: its leaf asks. Of the
    read-only leaves only a session, a pager and a redraw hold the terminal (shell, logs, status
    --watch)."""
    for path, _, leaf in _leaves():
        if leaf.word is not None:
            assert surface.holds_terminal(list(path)), path
        if leaf.cls == "read-only" and surface.holds_terminal(list(path)):
            assert leaf.path in {("shell",), ("logs",)}, path
    assert surface.holds_terminal(["status", "--watch"]) and not surface.holds_terminal(["status"])


# --------------------------------------------------------------------------- what the handlers read

_SOURCE = Path(__file__).parents[2] / "src" / "dsql_fallback_replicator"
# The calls that read the terminal: prompt's question and line, the password's getpass (any
# ``getpass``), input().
_READS = {("dsql_fallback_replicator.cli.prompt", "_ask"), ("dsql_fallback_replicator.cli.prompt", "ask_word"),
          ("dsql_fallback_replicator.cli.prompt", "ask_line"),
          ("dsql_fallback_replicator.cli.password_cmd", "ask_password")}
# A read-only leaf whose handler reaches a question for another leaf it serves too.
_SHARED_HANDLER = {("config",): "cmd_config serves config set and config set-password; config alone prints"}


def _module(path: Path) -> str:
    parts = list(path.relative_to(_SOURCE.parent).with_suffix("").parts)
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _call_graph() -> tuple[dict[tuple[str, str], set[tuple[str, str]]], set[tuple[str, str]]]:
    """Each function of the package (module, name; a method by its name in its module) and the
    package's functions it calls or passes on (a name or ``module.name`` its imports resolve,
    ``self.name``), and the functions that call ``getpass`` or ``input`` themselves. Rough, and so
    on the side of reaching more."""
    import ast

    graph: dict[tuple[str, str], set[tuple[str, str]]] = {}
    direct: set[tuple[str, str]] = set()
    for path in _SOURCE.rglob("*.py"):
        module, package = _module(path), path.name == "__init__.py"
        tree = ast.parse(path.read_text())
        names: dict[str, tuple[str, str]] = {}      # alias -> ("module", name) or ("name", module.name)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                base = module.split(".")[:None if package else -1]
                base = base[:len(base) - node.level + 1] if node.level else []
                source = ".".join([*base, *(node.module.split(".") if node.module else [])])
                for alias in node.names:
                    full = f"{source}.{alias.name}"
                    kind = "module" if (_SOURCE.parent / full.replace(".", "/")).with_suffix(".py").exists() \
                        or (_SOURCE.parent / full.replace(".", "/")).is_dir() else "name"
                    names[alias.asname or alias.name] = (kind, full)
        defined = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}

        def resolved(name: str, attribute: Optional[str] = None) -> Optional[tuple[str, str]]:
            if attribute is None:
                if name in names and names[name][0] == "name":
                    return tuple(names[name][1].rsplit(".", 1))     # type: ignore[return-value]
                return (module, name) if name in defined else None
            if name in ("self", "cls"):
                return module, attribute
            if name in names and names[name][0] == "module":
                return names[name][1], attribute
            return None

        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            calls = graph.setdefault((module, node.name), set())
            for sub in ast.walk(node):
                if isinstance(sub, ast.Call) and (isinstance(sub.func, ast.Name) and sub.func.id == "input"
                                                  or isinstance(sub.func, ast.Attribute)
                                                  and sub.func.attr == "getpass"):
                    direct.add((module, node.name))
                if isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Load):
                    found = resolved(sub.id)
                elif isinstance(sub, ast.Attribute) and isinstance(sub.value, ast.Name):
                    found = resolved(sub.value.id, sub.attr)
                else:
                    found = None
                if found is not None:
                    calls.add(found)
    return graph, direct


def _reads_the_terminal(start: tuple[str, str], graph: dict[tuple[str, str], set[tuple[str, str]]],
                        direct: set[tuple[str, str]]) -> bool:
    seen, todo = set(), [start]
    while todo:
        function = todo.pop()
        if function in seen:
            continue
        seen.add(function)
        if function in _READS or function in direct:
            return True
        todo += [called for called in graph.get(function, ()) if called in graph]
    return False


def _handlers() -> Iterator[tuple[tuple[str, ...], Any]]:
    """Each parser leaf's path and the handler it runs (``set_defaults(handler=)``, a verb's own
    from a dict)."""
    from dsql_fallback_replicator.cli.main import build_parser

    def walk(parser: argparse.ArgumentParser, path: tuple[str, ...]) -> Iterator[tuple[tuple[str, ...], Any]]:
        for action in parser._actions:
            if isinstance(action, argparse._SubParsersAction):
                for name, child in action.choices.items():
                    yield from walk(child, (*path, name))
                return
        handler = parser.get_default("handler")
        yield path, handler.get(path[-1]) if isinstance(handler, dict) else handler

    yield from walk(build_parser(), ())


def test_a_leaf_whose_handler_reads_the_terminal_is_one_that_asks() -> None:
    """The other way round from the registry (HOLDS-TERMINAL-ONE-DIRECTION): a leaf whose handler
    can reach a question, a line, a password or input() is one holds_terminal says asks, so that a
    new read-only leaf with a prompt cannot pass by steps() and the sweep. A read-only leaf may be
    passed over only for a handler it shares with a write (``_SHARED_HANDLER``, with why)."""
    graph, direct = _call_graph()
    reading = []
    for path, handler in _handlers():
        assert handler is not None, path
        leaf, _, _ = surface._leaf_words(list(path))
        assert leaf is not None, path
        if _reads_the_terminal((handler.__module__, handler.__name__), graph, direct):
            reading.append(leaf.path)
            assert surface.holds_terminal(list(path)) or leaf.path in _SHARED_HANDLER, (path, handler.__name__)
    # The analysis sees the questions it must: a word, a line, a password. (A shell's session is
    # the client's, and shell --write asks nothing since G12: holds_terminal knows the session.)
    assert {("init",), ("admin", "state", "unfreeze"), ("config", "set-password"), ("teardown",),
            ("config",)} <= set(reading), reading
    assert not {("status",), ("check",), ("admin", "dlq"), ("admin", "transactions")} & set(reading), reading


def test_the_options_holds_terminal_reads_are_the_parser_s() -> None:
    """Each option that changes whether a leaf asks is one its parser takes (shell's -c and -f are
    the SQL client's, passed on)."""
    options = {leaf.path: given for _, given, leaf in _leaves()}
    reads = {("logs",): {"--activity", "-f", "--no-pager"}, ("status",): {"--watch"}, ("shell",): {"--write", "--yes"},
             ("run",): {"--check", "--dry-run", "--reset-crash-limit", "--yes"},
             ("rollback",): {"--dry-run", "--apply", "--yes", "--json"}, ("verify",): {"--pk", "--yes"},
             ("configure",): {"--example"}}
    for path, flags in reads.items():
        assert flags <= options[path], (path, flags - options[path])


# --------------------------------------------------------------------------- where blocks are made


def test_steps_cuts_after_a_command_that_asks_and_where_the_machine_changes() -> None:
    status, start, logs = Command("dfr status"), Command("dfr start"), Command("dfr logs")
    stream = Command("cd ~/dfr-setup && ./dfr-run stream", where="admin shell")
    assert steps([status, start, logs]) == [("host", [status, start]), ("host", [logs])]
    assert steps([stream, status, Command("dfr admin dlq")]) == [
        ("admin shell", [stream]), ("host", [status, Command("dfr admin dlq")])]
    assert steps([logs, logs]) == [("host", [logs]), ("host", [logs])]
    assert steps([]) == []


def test_command_lines_put_each_block_after_a_question_under_then() -> None:
    """The host's renderer: the asking command ends its block, the next goes under then: with
    what its step does (output.step_note), tagged when it runs on the other machine."""
    reset, start, resync = rebuild_after_stream_replaced_commands()
    lines = command_lines("accept the new stream and load every table again", (reset, start, resync), here="host",
                          label="next:", label_indent=0, width=76)
    assert lines == ["next: [host] accept the new stream and load every table again:",
                     f"    {reset.text}", "then: start replication:", f"    {start.text}",
                     "then: load every table from DSQL:", f"    {resync.text}"]
    assert asking_guard.text_problems("\n".join(lines)) == []


# The return to DSQL after a rollback (unfreeze's next:, start's and check's [state_dropped]).
_RECIPE = (Command("dfr init"), Command("dfr start"), Command("dfr admin resync --all"), Command("dfr verify"))
_RECIPE_NOTES = ["check and prepare the target", "start replication", "load every table from DSQL",
                 "compare with DSQL"]


def test_a_recipe_reads_the_same_under_next_and_under_an_item() -> None:
    """Each step after the first says what it does, under a screen's next: as under an item's →
    (BARE-THEN: four bare then: lines under next:, four then: [host]: under the item). Since the
    2026-12-18 skeleton a default screen prints no then: (the first step only; the next screen
    gives the next): the item's recipe is the full rendering's (--verbose, the record)."""
    from dsql_fallback_replicator.cli.report import Report, render_text

    assert [output.step_note(before, command) for before, command in zip(_RECIPE, _RECIPE[1:])] == _RECIPE_NOTES[1:]
    next_text = "\n".join(command_lines("rebuild the target from DSQL, in this order", _RECIPE, here="host",
                                        label="next:", label_indent=0, width=76))
    item = Check("fail", "state", "the replication state was dropped", action="rebuild the target from DSQL",
                 commands=_RECIPE, code="state_dropped")
    report = Report("start", "config.yaml", [item], exit_code=1)
    item_text = render_text(report, verbose=True)
    for note in _RECIPE_NOTES[1:]:
        assert f"\nthen: {note}:\n" in next_text, next_text
        assert f"then: [host] {note}:\n" in item_text, item_text
    assert not re.search(r"then:( \[host\])?:$", next_text + "\n" + item_text, re.M)
    shown = render_text(report)
    assert "then:" not in shown and shown.endswith("    dfr init"), shown
    assert asking_guard.text_problems(shown) == asking_guard.text_problems(item_text) == []


def test_a_listing_ends_its_block_before_the_change_of_what_it_lists() -> None:
    """HUMAN-STEP: the dead letters' list, then the person fixes the cause, then the replay; pasted
    as one block, the replay asked at once, before the cause could be fixed."""
    from dsql_fallback_replicator.apply.replication import DLQ_AT_START_COMMANDS

    listing, replay, start = DLQ_AT_START_COMMANDS
    assert steps(DLQ_AT_START_COMMANDS) == [("host", [listing]), ("host", [replay]), ("host", [start])]
    assert output.step_note(listing, replay) == "once the cause is fixed, replay them"
    assert output._lists_for(Command("dfr admin transactions"), Command("dfr admin transactions ack --all"))
    assert not output._lists_for(Command("dfr status"), Command("dfr start"))
    assert not output._lists_for(Command("dfr admin dlq replay --all"), Command("dfr admin dlq replay --all"))


def test_an_error_s_two_ways_are_two_blocks() -> None:
    """CFG-EXAMPLE-LOST: configure without a terminal gives both ways, each with its exact
    command, the --example one under a second next: that says "or"; the document names both.
    Since the 2026-12-18 skeleton the default screen has one next: (tagged, at column 0) and the
    second way is the full rendering's (--verbose, the record), still a block of its own."""
    from dsql_fallback_replicator.cli.configure_cmd import run_configure
    from dsql_fallback_replicator.cli.report import error_json
    from dsql_fallback_replicator.errors import ConfigError
    import io

    with pytest.raises(ConfigError) as refused:
        run_configure(io.StringIO(), stdin=io.StringIO(""), err=io.StringIO())
    # A refusal before anything was asked (configure_cmd): refused:, never error:.
    assert output.format_error(refused.value) == """\
refused: the questions need a terminal

next: [host] run it in a terminal:
    dfr configure"""
    full = output.format_error(refused.value, verbose=True)
    assert full == """\
refused: the questions need a terminal

next: [host] run it in a terminal:
    dfr configure

next: [host] or print every setting, explained, into a file to edit:
    cd ~ && dfr configure --example > config.yaml""", full
    assert asking_guard.text_problems(full) == [], full
    error = error_json(refused.value, command="configure", config=None)["error"]
    assert error["note"] == "run it in a terminal; or print every setting, explained, into a file to edit"
    assert [c["text"] for c in error["commands"]] == ["dfr configure", "cd ~ && dfr configure --example > config.yaml"]


def test_a_report_s_item_and_its_next_keep_the_rule() -> None:
    """An item's → and next: of one report, rendered: the drop's question apart from the take-down,
    the start apart from the watch. Since the 2026-12-18 skeleton the later steps (then:) are
    the full rendering's (--verbose, the record); the default screen stops after each first step,
    so the question is still the last line of its block."""
    from dsql_fallback_replicator.cli.report import Report, render_text

    item = Check("fail", "triggers", "2 triggers saved", action="drop them for good (it asks first)",
                 commands=(Command("dfr admin state drop"), Command("dfr teardown")), code="kept")
    report = Report("teardown", "config.yaml", [item], next_note="start, then watch it",
                    next=(Command("dfr start"), Command("dfr status --watch")), exit_code=1)
    text = render_text(report, verbose=True)
    assert asking_guard.text_problems(text) == [], text
    assert "    dfr admin state drop\n" in text and "then: [host] take the host part down:\n    dfr teardown\n" in text, text
    assert "    dfr start\nthen: watch it:\n    dfr status --watch" in text, text
    shown = render_text(report)
    assert asking_guard.text_problems(shown) == [], shown
    assert "    dfr admin state drop\n" in shown and "dfr teardown" not in shown and "then:" not in shown, shown
    assert shown.endswith("next: [host] start, then watch it:\n    dfr start"), shown


def test_the_scripts_block_refuses_a_command_that_asks_before_its_last() -> None:
    with pytest.raises(ValueError, match="'dfr init' asks"):
        setup_cmd._blk("dfr init", "dfr start")
    assert setup_cmd._blk("dfr status", "dfr start") == 'blk "$(cmd dfr status; cmd dfr start)"'
    assert setup_cmd._steps(*rebuild_after_stream_replaced_commands(), indent="  ") == [
        '  blk "$(cmd dfr admin checkpoint reset --all --to oldest --accept-stream-replaced)"',
        '  say "" "" "then: [host] start replication:"', '  blk "$(cmd dfr start)"',
        '  say "" "" "then: [host] load every table from DSQL:"', '  blk "$(cmd dfr admin resync --all)"']


# --------------------------------------------------------------------------- the sweep


def test_a_statement_is_a_line_its_continuations_and_a_compound_command_whole() -> None:
    assert asking_guard.statements(["    dfr config set a=b \\", "      c=d", "    dfr start"]) == [
        "dfr config set a=b c=d", "dfr start"]
    bootstrap = ["if ./dfr-fetch clone; then", "  ./dfr-run clone --local", "fi", ""]
    assert asking_guard.statements(["cd ~/dfr-setup", *bootstrap]) == [
        "cd ~/dfr-setup", "if ./dfr-fetch clone; then; ./dfr-run clone --local; fi"]
    # The bootstrap's last if runs ./dfr-run, which asks: it is the block's last statement.
    assert asking_guard.block_problems(["cd ~/dfr-setup", *bootstrap]) == []


def test_the_sweep_finds_a_question_before_a_block_s_last_line() -> None:
    assert asking_guard.block_problems(["    dfr start", "    dfr status"]) == [
        "'dfr start' asks, but is not the last line of its block ['dfr start', 'dfr status']"]
    assert asking_guard.block_problems(["    dfr status", "    dfr start"]) == []
    # tools 4's dfr-fetch: less and its run line under one next:, without markers.
    tools4 = "next: read it, then run that copy:\n    less ~/dfr-setup/dfr-clone.sh\n" \
             "    cd ~/dfr-setup && ./dfr-run clone --local\n"
    assert len(asking_guard.text_problems(tools4)) == 1
    fixed = "next: read it:\n    less ~/dfr-setup/dfr-clone.sh\nthen: run that copy:\n" \
            "    cd ~/dfr-setup && ./dfr-run clone --local\n"
    assert asking_guard.text_problems(fixed) == []
    marked = "\n".join(["note:", output.copy_marker(2, indent=2), "    dfr logs", "    dfr start",
                        output.copy_marker(None, indent=2)])
    assert len(asking_guard.text_problems(marked)) == 1


def test_a_comment_runs_nothing_and_hides_nothing() -> None:
    """A comment's words open no compound command (``if``, ``do``, ``case``, ``{`` in it hid every
    line after it), and a line of a comment alone is a statement: after a command that asks, it
    is that command's answer."""
    assert asking_guard.statements(["# start it if it stopped", "dfr start", "dfr status"]) == [
        "# start it if it stopped", "dfr start", "dfr status"]
    assert len(asking_guard.block_problems(["# start it if it stopped", "dfr start", "dfr status"])) == 1
    for comment in ("# do it now", "# if it stopped", "# case: a restart", "# { see below }"):
        assert len(asking_guard.block_problems([f"dfr start   {comment}", "dfr status"])) == 1, comment
        assert asking_guard.block_problems([f"dfr status   {comment}", "dfr start"]) == [], comment
    assert len(asking_guard.text_problems("next: start it, then look:\n    dfr start   # if it stopped\n"
                                          "    dfr status\n")) == 1
    assert len(asking_guard.block_problems(["dfr start", "# then look"])) == 1
    # Inside a compound command a comment is left out, and the rest stays one statement.
    assert asking_guard.statements(["if true; then", "  # the start asks", "  dfr start", "fi", "dfr status"]) == [
        "if true; then; dfr start; fi", "dfr status"]


def test_a_placeholder_is_a_word_not_standard_input() -> None:
    """``<ISO time>`` is filled in by a person: the runbook's two replays in one fence were one
    block of two questions (the guard read the placeholder as ``< file``)."""
    two = ["dfr admin checkpoint replay --table schema.table --since <ISO time>",
           "dfr admin checkpoint replay --shard <id> --from <sequence> --to <sequence>"]
    assert len(asking_guard.block_problems(two)) == 1
    assert asking_guard.block_problems(["psql -h db < q.sql", "dfr status"]) == []


def test_the_sweep_is_live_for_copy_block_and_what_a_child_prints() -> None:
    """The hooks the conftest installs: each dfr module's copy_block, subprocess's output."""
    modules = [module for name, module in sys.modules.items()
               if name.startswith("dsql_fallback_replicator") and hasattr(module, "copy_block")]
    assert modules and all(module.copy_block is asking_guard._copy_block for module in modules)
    asking_guard.problems()
    output.copy_block(["    dfr init", "    dfr start"])
    subprocess.run(["printf", "next: x:\\n    less f\\n    dfr status\\n"], capture_output=True, text=True,
                   check=True)
    found = asking_guard.problems()
    assert len(found) == 2 and "'dfr init' asks" in found[0] and "'less f' asks" in found[1], found


# The teardown's kept triggers as the regression would print them in-process, two ways that pass
# by copy_block: markers by hand, and two one-line blocks under one label.
_DROP, _AGAIN = "    dfr admin state drop --drop-freeze --force", "    dfr teardown"
_BY_HAND = "\n".join(["next: drop them for good (it asks first), then take the host part down again:",
                      output.copy_marker(2, indent=2), _DROP, _AGAIN, output.copy_marker(None, indent=2)])
_UNDER_ONE_LABEL = "\n".join(["next: drop them for good (it asks first), then take the host part down again:",
                              _DROP, _AGAIN])


@pytest.mark.parametrize("screen", [_BY_HAND, _UNDER_ONE_LABEL], ids=["markers by hand", "two blocks, one label"])
def test_the_sweep_reads_a_screen_written_in_process(screen: str, capsys: pytest.CaptureFixture[str]) -> None:
    """A screen a test renders in-process, whatever built its blocks: read back from an
    io.StringIO, or from capsys."""
    import io

    asking_guard.problems()
    written = io.StringIO()
    written.write(screen + "\n")
    assert written.getvalue() == screen + "\n"
    [found] = asking_guard.problems()
    assert "'dfr admin state drop --drop-freeze --force' asks" in found, found
    print(screen)
    capsys.readouterr()
    [found] = asking_guard.problems()
    assert "'dfr admin state drop --drop-freeze --force' asks" in found, found


def test_the_sweep_reads_what_a_pseudo_terminal_shows() -> None:
    """A screen a test reads from a pseudo-terminal's leader (pty.fork, openpty): checked when the
    leader is closed, or the test ends."""
    import os
    import pty

    asking_guard.problems()
    leader, follower = pty.openpty()
    os.write(follower, ("next: x:\r\n    \x1b[1mless f\x1b[m\r\n    dfr status\r\n").encode())
    os.read(leader, 4096)
    os.close(follower)
    os.close(leader)
    [found] = asking_guard.problems()
    assert "'less f' asks" in found, found


# --------------------------------------------------------------------------- the guides

_FENCE = re.compile(r"^( *)```(\w*)\n(.*?)^\1```$", re.M | re.S)


@pytest.mark.parametrize("name", ["docs/runbook.md", "docs/getting-started.md", "docs/getting-started.ko.md",
                                  "README.md"])
def test_the_guides_blocks_keep_the_rule_too(name: str) -> None:
    """A fence is copied whole (a browser's copy button): a bash block's command that asks is its
    last statement (the no-editor env file's reads sit in braces, read whole before they run;
    ``git clone`` asks for the user name, so the install is a block of its own), and a screen
    quoted keeps the rule as dfr prints it. The README's lists, one command and its comment a
    line, are ``text`` fences: a list to read, no block to paste."""
    text = (Path(__file__).parents[2] / name).read_text()
    found = []
    for match in _FENCE.finditer(text):
        indent, kind, body = len(match.group(1)), match.group(2), match.group(3)
        lines = [line[indent:] for line in body.splitlines()]
        problems = asking_guard.block_problems(lines) if kind == "bash" else asking_guard.text_problems("\n".join(lines))
        found += [f"line {text[:match.start()].count(chr(10)) + 1}: {problem}" for problem in problems]
    assert found == [], "\n".join(found)
