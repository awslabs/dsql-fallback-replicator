# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Every command an operator is told to run works as printed on the replicator host (D108).

Actions, ``next:`` lines and hints are copied into a shell. The replicator's commands go through
the ``dfr`` wrapper (bare ``admin dlq list`` is not on PATH, and the raw program needs the
configuration and the env file), and the unit and its journal need ``sudo``.

The static scan reads the sources under ``src``:

- every string in an action position (an ``action=`` or ``note=`` argument, the fourth argument
  of ``Checklist.add``, ``health.ACTIONS``, a ``next:`` line) for a bare command or one without
  sudo; prose that only names a command ("frozen by rollback --apply") is left alone elsewhere;
- every ``dfr ...`` in those texts, in the hint constants and the notices, through the parser as
  the wrapper passes it on;
- every ``Command(...)``, ``dfr(...)``, ``aws(...)`` and ``shell_sql(...)`` with ``problems()``;
- every string that is not a docstring, for a command between backticks (H19, H30);
- the strict check: an action position names no command inline; the command goes in
  ``commands=`` (§3.7).

What a module may still do is in its data file, ``tests/unit/d108/<dotted module>.txt``:

    pending                     action positions may still name commands inline
    backticks                   backticks around commands are tolerated
    allow <snippet>             a documented exception (a text holding it is not scanned)
    filled-later <placeholder>  a placeholder the code fills before printing
    later <snippet>             a printed command its owner fixes in a later wave
    with-yes <snippet>          a person's command that still carries --yes
    old-names <snippet>         a printed old name (dfr tables, dfr restart)
    run-check <snippet>         a printed dfr run --check without --json
    shell-write <snippet>       a read-only dfr shell -c whose SQL does not only read
    removed <snippet>           a printed form that no longer parses (dfr rollback --drill)

The last five are §3.9's tolerances (``runnable_checks``): each holds for a command that holds the
snippet, here for the module's own commands and, in the checks of what a test rendered, for every
module's. The group that converts a module deletes its lines; a module with nothing left has no
data file. ``cli/surface.py`` is not scanned: its aliases name the old commands on purpose.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Optional

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.runnable import (
    Command,
    after_config_change,
    aws,
    dfr,
    quote,
    rebuild_after_stream_replaced,
    rebuild_after_stream_replaced_commands,
    start_commands,
)
from dsql_fallback_replicator.sentinel import last_fatal_at
from dsql_fallback_replicator.supervisor import health

from .runnable_checks import (
    BARE_WORDS,
    DATA,
    PROSE_AFTER_DFR,
    TOLERANCE_WORDS,
    Tolerance,
    command_words,
    parser_commands,
    printed_commands,
    problems,
    problems_in,
    rendered_problems,
)

__all__ = ["problems_in"]       # other tests import it from here

SOURCE = Path(__file__).resolve().parents[2] / "src" / "dsql_fallback_replicator"
# Not scanned: the alias module names the old commands on purpose (S7).
EXEMPT = {"cli/surface.py"}


# ----------------------------------------------------------------------------- the data files

@dataclass
class ModuleData:
    """What ``tests/unit/d108/<module>.txt`` says about one source module."""

    pending: bool = False
    backticks: bool = False
    allow: list[str] = field(default_factory=list)
    filled_later: list[str] = field(default_factory=list)
    later: list[str] = field(default_factory=list)
    tolerated: list[Tolerance] = field(default_factory=list)

    def allowed(self, text: str) -> bool:
        return any(snippet in text for snippet in self.allow)

    def deferred(self, problem: str) -> bool:
        return any(snippet in problem for snippet in self.later)


def data_file(relative: str) -> Path:
    """``cli/init_cmd.py`` -> ``tests/unit/d108/cli.init_cmd.txt``."""
    return DATA / (relative.removesuffix(".py").replace("/", ".") + ".txt")


def parse_data(text: str, *, name: str = "") -> ModuleData:
    data = ModuleData()
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        word, _, value = line.partition(" ")
        value = value.strip()
        if word in ("pending", "backticks") and not value:
            setattr(data, word, True)
        elif word in ("allow", "later") and value:
            getattr(data, word).append(value)
        elif word == "filled-later" and re.fullmatch(r"<[^<>]+>", value):
            data.filled_later.append(value)
        elif word in TOLERANCE_WORDS and value:
            data.tolerated.append((word, value))
        else:
            raise ValueError(f"{name}:{number}: not a d108 line: {raw!r}")
    return data


def module_data(relative: str) -> ModuleData:
    path = data_file(relative)
    return parse_data(path.read_text(encoding="utf-8"), name=path.name) if path.exists() else ModuleData()


def _sources() -> Iterator[tuple[str, ast.AST, ModuleData]]:
    for path in sorted(SOURCE.rglob("*.py")):
        relative = path.relative_to(SOURCE).as_posix()
        if relative not in EXEMPT:
            yield relative, ast.parse(path.read_text(encoding="utf-8")), module_data(relative)


def test_every_data_file_names_a_module_and_says_something() -> None:
    modules = {data_file(path.relative_to(SOURCE).as_posix()).name for path in SOURCE.rglob("*.py")}
    for path in sorted(DATA.glob("*")):
        assert path.suffix == ".txt" and path.name in modules, f"{path.name}: no such module under src"
        data = parse_data(path.read_text(encoding="utf-8"), name=path.name)
        assert data != ModuleData(), f"{path.name} says nothing: delete it"


def test_every_module_is_converted() -> None:
    """The end check (§3.7, the merge check after wave 3a): no module may still name commands
    inline (pending), put them between backticks (backticks) or print one its owner fixes later
    (later). What is left is an allow or a filled-later line, each a documented exception. §3.9's
    tolerance lines go by step 3 (§8.8's merge check), each with its module's conversion."""
    left = {}
    for path in sorted(DATA.glob("*.txt")):
        data = parse_data(path.read_text(encoding="utf-8"), name=path.name)
        words = [word for word, there in (("pending", data.pending), ("backticks", data.backticks),
                                          ("later", bool(data.later))) if there]
        if words:
            left[path.name] = words
    assert left == {}


def test_the_data_lines_are_read_as_documented() -> None:
    data = parse_data("# a comment\npending\nbackticks\nallow dfr x\nfilled-later <table>\n"
                      "later dfr admin dlq replay\nwith-yes dfr admin resync\nremoved dfr rollback --drill\n")
    assert data == ModuleData(True, True, ["dfr x"], ["<table>"], ["dfr admin dlq replay"],
                              [("with-yes", "dfr admin resync"), ("removed", "dfr rollback --drill")])
    for bad in ("strict", "filled-later table", "with-yes", "old-name dfr tables"):
        with pytest.raises(ValueError):
            parse_data(bad)


def test_the_tolerance_lines_name_a_command_their_module_may_print() -> None:
    """Each tolerance line's snippet is a dfr command (or dfr-run's) and its word one of §3.9's."""
    for path in sorted(DATA.glob("*.txt")):
        for word, snippet in parse_data(path.read_text(encoding="utf-8"), name=path.name).tolerated:
            assert word in TOLERANCE_WORDS and snippet.startswith(("dfr ", "cd ~/dfr-setup")), (path.name, snippet)


def test_the_alias_module_is_not_scanned() -> None:
    assert EXEMPT == {"cli/surface.py"} and (SOURCE / "cli" / "surface.py").exists()
    assert "cli/surface.py" not in {relative for relative, _, _ in _sources()}


# ----------------------------------------------------------------------------- reading the sources

# A replicator command without the wrapper in front of it. The command words come from the registry
# (runnable_checks.BARE_WORDS: its commands and old names) and its admin groups.
_DAILY = sorted(BARE_WORDS - {"dsql-fallback-replicator", "admin"})
_GROUPS = sorted({leaf.path[1] for leaf in surface.LEAVES if leaf.path[:1] == ("admin",)})
BARE = re.compile(
    r"(?<!dfr )(?<![\w./-])("
    rf"admin (?:{'|'.join(_GROUPS)})\b"
    r"|verify --|rollback --(?:apply|dry-run|verify|json|force)|status --(?:verbose|json|watch|tables)"
    r"|run --(?:dry-run|reset-crash-limit|check)|setup (?:sql|prepare|aws|ddl|cloudformation)\b|init --confirm"
    r"|configure --example|tables --|logs --activity"
    rf"|`(?:{'|'.join(_DAILY)})`)")
# The service's own commands go through the wrapper too: dfr start, stop, restart, disable, logs.
NO_SUDO = re.compile(r"\b(?:systemctl (?:start|stop|restart|try-restart|enable|disable)\b|journalctl -u)")
# A command named inline in prose, which the strict check refuses in an action position (§3.7).
INLINE = re.compile(rf"(?<![\w./`-])(?:dfr {PROSE_AFTER_DFR}(?=[a-z-])|aws [a-z]|sudo [a-z-]|systemctl [a-z]"
                    r"|journalctl\b)")
# A command between backticks: a pasted line would run it as command substitution.
BACKTICKED = re.compile(r"`(?:dfr|aws|sudo) [^`]*`")
# Constants that hold a hint or an action, printed where they are used (EXAMPLE_HINT).
HINT_NAME = re.compile(r"(?:^|_)(?:HINT|ACTION|STEP)S?$")
# The calls that build a Command (runnable.py).
COMMAND_CALLS = {"Command", "dfr", "aws", "shell_sql"}


def _text(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "{}" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _text(node.left), _text(node.right)
        return (left or "{}") + (right or "{}") if left or right else None
    return None


def _docstrings(tree: ast.AST) -> set[int]:
    return {id(n.value) for n in ast.walk(tree) if isinstance(n, ast.Expr)}


def _call_name(node: ast.Call) -> str:
    return node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")


def _action_positions(tree: ast.AST) -> Iterator[ast.AST]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            yield from (kw.value for kw in node.keywords if kw.arg in ("action", "more", "note"))
            if _call_name(node) == "add" and len(node.args) >= 4:
                yield node.args[3]
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names = {t.id for t in targets if isinstance(t, ast.Name)}
            if "ACTIONS" in names and isinstance(node.value, ast.Dict):
                yield from (v for v in node.value.values if v is not None)
            elif names & {"action", "fix", "how", "note"} and node.value is not None:
                yield node.value


def _whole_texts(node: ast.AST) -> Iterator[tuple[int, str]]:
    """The texts in ``node``, each whole: an f-string's parts are not commands of their own."""
    text = _text(node)
    if text is not None:
        yield node.lineno, text  # type: ignore[attr-defined]
        return
    if isinstance(node, ast.Compare):    # the condition of an action ("... if role == 'admin' else ...")
        return
    for child in ast.iter_child_nodes(node):
        yield from _whole_texts(child)


def _all_texts(tree: ast.AST) -> Iterator[tuple[int, str]]:
    """Every string that is not a docstring, each whole (an f-string or a sum of strings once)."""
    docstrings = _docstrings(tree)
    parts = {id(part) for n in ast.walk(tree) if isinstance(n, (ast.JoinedStr, ast.BinOp)) and _text(n)
             for part in ast.walk(n) if part is not n}
    for node in ast.walk(tree):
        if id(node) in docstrings or id(node) in parts:
            continue
        text = _text(node)
        if text is not None:
            yield node.lineno, text  # type: ignore[attr-defined]


# ----------------------------------------------------------------------------- the scans

def _findings() -> list[str]:
    """A bare replicator command, or the unit's own commands without the wrapper, in an action
    position or a next: line."""
    found = []
    for relative, tree, data in _sources():
        docstrings = _docstrings(tree)
        texts: list[tuple[int, str]] = []
        for position in _action_positions(tree):
            for sub in ast.walk(position):
                text = _text(sub)
                if text is not None:
                    texts.append((sub.lineno, text))  # type: ignore[attr-defined]
        for node in ast.walk(tree):
            text = None if id(node) in docstrings else _text(node)
            if text is not None and (text.lstrip().startswith("next:") or NO_SUDO.search(text)):
                texts.append((node.lineno, text))  # type: ignore[attr-defined]
        for line, text in texts:
            if data.allowed(text):
                continue
            bare, unsudoed = BARE.search(text), NO_SUDO.search(text)
            if bare or unsudoed:
                word = (bare or unsudoed).group(0)  # type: ignore[union-attr]
                found.append(f"{relative}:{line}: {word!r} in {text[:120]!r}")
    return found


def _printed_texts(tree: ast.AST) -> Iterator[tuple[int, str]]:
    """(line, text) of every text in an action position, next: line, hint constant or notice."""
    docstrings = _docstrings(tree)
    positions = list(_action_positions(tree))
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and HINT_NAME.search(t.id)
                                                for t in node.targets):
            positions.append(node.value)
        elif isinstance(node, ast.Call) and node.args and _call_name(node) in ("notify", "_notify"):
            positions.append(node.args[-1])
    parts = {id(part) for n in ast.walk(tree) if isinstance(n, (ast.JoinedStr, ast.BinOp)) and _text(n)
             for part in ast.walk(n) if part is not n}
    positions += [n for n in ast.walk(tree) if id(n) not in docstrings and id(n) not in parts
                  and re.search(r"(?:^|\n)\s*next:", _text(n) or "")]
    seen: set[tuple[int, str]] = set()
    for position in positions:
        for line, text in _whole_texts(position):
            if (line, text) not in seen:
                seen.add((line, text))
                yield line, text


def _parser_findings() -> list[str]:
    found = set()
    for relative, tree, data in _sources():
        for line, text in _printed_texts(tree):
            if data.allowed(text):
                continue
            for problem in problems_in(text, backticks_allowed=data.backticks, filled_later=data.filled_later,
                                       tolerate=data.tolerated):
                if not data.deferred(problem):
                    found.add(f"{relative}:{line}: {problem}")
    return sorted(found)


def _true(node: Optional[ast.AST]) -> bool:
    return isinstance(node, ast.Constant) and node.value is True


def _confirmed_calls(tree: ast.AST) -> set[int]:
    """The calls that build a confirmed Command (S4): ``confirmed=True`` on the call or on the call
    around it (``replace(dfr(…), confirmed=True)``, ``Command(text, where, True)``), and an
    ``Ask``'s commands with their flag (its third argument, ``with_flag``), which
    ``preview_then_ask`` prints confirmed."""
    found: set[int] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg}
        marked: list[ast.AST] = []
        if _true(keywords.get("confirmed")):
            marked += [node, *node.args]
        if _call_name(node) == "Command" and len(node.args) >= 3 and _true(node.args[2]):
            marked.append(node)
        if _call_name(node) == "Ask":
            marked += [*node.args[2:3], *([keywords["with_flag"]] if "with_flag" in keywords else [])]
        found |= {id(sub) for part in marked for sub in ast.walk(part) if isinstance(sub, ast.Call)}
    return found


def _command_of(call: ast.Call, *, confirmed: bool = False) -> Optional[Command]:
    """The Command a literal call builds, with ``{}`` for what is known only at run time; None when
    its text is not known (a name, a join)."""
    name = _call_name(call)
    texts = [_text(arg) if not isinstance(arg, ast.Starred) else None for arg in call.args]
    keywords = {kw.arg: kw.value for kw in call.keywords if kw.arg}
    if name == "Command":
        if not texts or texts[0] is None:
            return None
        where = _text(keywords["where"]) if "where" in keywords else texts[1] if len(texts) > 1 else "host"
        return Command(texts[0], where if where in ("host", "admin shell") else "host",  # type: ignore[arg-type]
                       confirmed=confirmed)
    words = [text if text is not None else "{}" for text in texts]
    if name == "dfr":
        return Command(" ".join(["dfr", *(w if "{}" in w else quote(w) for w in words)]),
                       confirmed=confirmed) if words else None
    if name == "aws":
        region = _text(keywords["region"]) if "region" in keywords else "{}"
        if len(words) < 2:
            return None
        built = [w if "{}" in w else quote(w) for w in words]
        return Command(" ".join(["aws", *built, "--region", region or "{}"]), where="admin shell")
    if name == "shell_sql" and texts and texts[0] is not None:
        on = _text(keywords["on"]) if "on" in keywords else "target"
        write = _true(keywords.get("write"))
        return Command(f'dfr shell {on}{" --write" if write else ""} -c "{texts[0]}"', confirmed=confirmed)
    return None


def _module_commands(tree: ast.AST) -> Iterator[tuple[int, Command | ValueError]]:
    """(line, Command) of every Command, dfr(), aws() and shell_sql() a module builds from literals,
    or the ValueError of one that is no Command at all."""
    confirmed = _confirmed_calls(tree)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _call_name(node) in COMMAND_CALLS:
            try:
                command = _command_of(node, confirmed=id(node) in confirmed)
            except ValueError as exc:
                yield node.lineno, exc
                continue
            if command is not None:
                yield node.lineno, command


def _command_findings() -> list[str]:
    """Every Command, dfr(), aws() and shell_sql() under src, through problems()."""
    found = []
    for relative, tree, data in _sources():
        for line, command in _module_commands(tree):
            if isinstance(command, ValueError):
                found.append(f"{relative}:{line}: {command}")
                continue
            if data.allowed(command.text):
                continue
            for problem in problems([command], known_placeholders=data.filled_later, tolerate=data.tolerated):
                if not data.deferred(problem):
                    found.append(f"{relative}:{line}: {problem}")
    return found


def _backtick_findings() -> list[str]:
    """A command between backticks in any string but a docstring, unless the module says
    ``backticks`` (H19: init's baseline line; H30: an item's detail)."""
    found = []
    for relative, tree, data in _sources():
        if data.backticks:
            continue
        for line, text in _all_texts(tree):
            match = BACKTICKED.search(text)
            if match and not data.allowed(text):
                found.append(f"{relative}:{line}: {match.group(0)!r} between backticks")
    return found


def _strict_findings() -> list[str]:
    """An action position that names a command inline, in a module that is not ``pending``."""
    found = []
    for relative, tree, data in _sources():
        if data.pending:
            continue
        for position in _action_positions(tree):
            for line, text in _whole_texts(position):
                match = INLINE.search(text)
                if match and not data.allowed(text):
                    found.append(f"{relative}:{line}: {match.group(0).strip()!r} inline in {text[:100]!r}: "
                                 "put it in commands=")
    return found


def test_every_action_names_commands_as_they_run_on_the_host() -> None:
    assert _findings() == []


def test_every_printed_command_parses_as_printed() -> None:
    assert _parser_findings() == []


def test_every_command_built_in_src_runs_as_printed() -> None:
    assert _command_findings() == []


def test_no_string_puts_a_command_between_backticks() -> None:
    assert _backtick_findings() == []


def test_the_strict_modules_name_no_command_inline() -> None:
    assert _strict_findings() == []


# ----------------------------------------------------------------------------- the scans find what they look for

def _scan(source: str, data: str = "") -> dict[str, list[str]]:
    """The scans over one module's source, with its data file's text."""
    tree, module = ast.parse(source), parse_data(data)
    backticks = [] if module.backticks else [m.group(0) for _, t in _all_texts(tree)
                                             for m in [BACKTICKED.search(t)] if m and not module.allowed(t)]
    strict = [] if module.pending else [t for p in _action_positions(tree) for _, t in _whole_texts(p)
                                        if INLINE.search(t) and not module.allowed(t)]
    commands = []
    for _, command in _module_commands(tree):
        assert isinstance(command, Command), command
        commands += [p for p in problems([command], known_placeholders=module.filled_later, tolerate=module.tolerated)
                     if not module.deferred(p)]
    return {"backticks": backticks, "strict": strict, "commands": commands}


def test_the_scan_finds_a_backticked_command_anywhere() -> None:
    # H19: in an item's detail; H30: in a plain lines.append.
    item = 'checks.add("info", "baseline", "load them with `dfr admin resync --all --yes` after the start")'
    plain = 'lines.append("  ! tables  `dfr tables` lists them")'
    assert _scan(item)["backticks"] == ["`dfr admin resync --all --yes`"]
    assert _scan(plain)["backticks"] == ["`dfr tables`"]
    assert _scan(plain, "backticks")["backticks"] == []
    assert _scan('"""`dfr tables` in a docstring."""')["backticks"] == []
    assert _scan('X = "the `status` word"')["backticks"] == []


def test_the_strict_check_finds_a_command_inside_the_prose() -> None:
    source = ('checks.add("fail", "lag", "run is not running", "start it: dfr start")\n'
              'raise E("x", action="see dfr logs")')
    assert len(_scan(source)["strict"]) == 2
    assert _scan(source, "pending")["strict"] == []
    assert _scan('checks.add("fail", "lag", "x", "start it", commands=(dfr("start"),))')["strict"] == []
    assert _scan('raise E("x", note="the dfr wrapper runs it")')["strict"] == []
    assert _scan('raise E("x", action="aws dsql get-stream shows it")')["strict"]


def test_the_scan_checks_every_command_it_can_read() -> None:
    assert _scan('dfr("verify", "--tables", "app.t")')["commands"] == []
    assert _scan('dfr("admin", "dlq", "--table", name)')["commands"] == []         # a bare noun (S21)
    assert _scan('dfr("admin", "dlq", "list", "--table", name)')["commands"] == [
        "'dfr admin dlq list --table {}': an old name: dfr admin dlq list is now dfr admin dlq"]
    assert _scan('dfr("admin", "dlq", "list")', "old-names dfr admin dlq list")["commands"] == []
    assert "without dfr" in _scan('Command("admin dlq list")')["commands"][0]      # a bare command (§3.7)
    assert "without dfr" in _scan('Command("check")')["commands"][0]               # the registry's words
    assert _scan('Command("sed -n 1p x")')["commands"] == []
    # A person's command asks (S4): a resync without --yes runs as printed; with it, only a
    # confirmed one does: marked, or an Ask's command with its flag (preview_then_ask's next:).
    assert _scan('dfr("admin", "resync", "--tables", "app.t")')["commands"] == []
    yes = 'dfr("admin", "resync", "--tables", "app.t", "--yes")'
    assert _scan(yes)["commands"] == ["'dfr admin resync --tables app.t --yes': carries --yes: for a person it asks "
                                      "instead (Command.confirmed only for a script's or a preview's line)"]
    assert _scan(yes, "with-yes dfr admin resync")["commands"] == []
    assert _scan(yes, "with-yes dfr admin dlq")["commands"] != []
    for confirmed in (f"replace({yes}, confirmed=True)", f'Ask("yes", "Type yes to start it", ({yes},))',
                      f"Ask('yes', 'q', with_flag=({yes},))", 'Command("dfr admin resync --all --yes", "host", True)',
                      'Command("dfr admin resync --all --yes", confirmed=True)'):
        assert _scan(confirmed)["commands"] == [], confirmed
    assert _scan('aws("rds", "describe-db-clusters", region="")')["commands"] == []    # dynamic: {}
    assert "aws command without --region" in _scan('Command("aws rds describe-db-clusters", where="admin shell")'
                                                   )["commands"][0]
    assert "leaves <table> to fill in" in _scan('dfr("verify", "--tables", "<table>")')["commands"][0]
    assert _scan('dfr("verify", "--tables", "<table>")', "filled-later <table>")["commands"] == []
    assert _scan('dfr("admin", "dlq", "replay", "--id", "3")', "later dfr admin dlq replay")["commands"] == []
    assert "unknown command snapshot" in _scan('dfr("snapshot")')["commands"][0]
    # The drill is gone with no alias (S44): a printed one fails until its module is converted.
    assert "--dry-run" in _scan('dfr("rollback", "--drill")')["commands"][0]
    assert _scan('dfr("rollback", "--drill")', "removed dfr rollback --drill")["commands"] == []


def test_the_scan_finds_a_bare_command() -> None:
    assert BARE.search("next: fix the cause, then `admin dlq replay --id N`")
    assert BARE.search("Stop run first: systemctl stop dsql-fallback-replicator") is None
    assert NO_SUDO.search("Stop run first: sudo systemctl stop dsql-fallback-replicator")
    assert BARE.search("next: dfr admin dlq replay --id 3") is None
    assert BARE.search("then `teardown` on the host") and BARE.search("run --check says no")
    assert BARE.search("then `check`") and BARE.search("rehearse it: rollback --dry-run")
    assert BARE.search("rehearse it: rollback --drill") is None      # not bare: gone (S44)
    assert NO_SUDO.search(start_commands()[0].text) is None and NO_SUDO.search(runnable.logs_command().text) is None


def test_status_actions_fill_in_what_the_document_knows() -> None:
    doc = {"tables": {"unmapped_new_tables": ["app.new"], "columns_not_replicated": {"app.orders": ["note"]}},
           "sentinel_detail": "3 consecutive fatal exits, the last at 2026-11-27 10:00:00 UTC: boom"}
    # The notes are prose (w2-status); the commands are commands_for's, filled in.
    assert [c.text for c in health.commands_for("unmapped_new", doc)] == [
        "dfr admin mapping refresh", "dfr admin resync --tables app.new"]          # it asks (S4)
    assert health.commands_for("columns_not_replicated", doc)[-1].text == "dfr admin resync --tables app.orders"
    assert health.commands_for("sentinel", doc)[0].text == "dfr logs --since '2026-11-27 10:00:00 UTC'"
    # Without the sentinel's line (another user's file) the command still runs, from the start.
    assert health.commands_for("sentinel", {})[0].text == "dfr logs"
    assert all("<" not in c.text for c in health.commands_for("headroom_expired", {}))
    assert "aws dsql get-stream" not in health.ACTIONS["stream_impaired"]
    assert all(problems_in(note) == [] for note in health.ACTIONS.values())


def test_the_sentinel_time_is_read_as_journalctl_takes_it() -> None:
    assert last_fatal_at("3 consecutive fatal exits, the last at 2026-11-27 10:00:00 UTC: boom") \
        == "2026-11-27 10:00:00 UTC"
    assert last_fatal_at("unreadable") is None


# ----------------------------------------------------------------------------- the parser test

def test_the_parser_test_finds_commands_that_do_not_run() -> None:
    def found(text: str) -> list[str]:
        return problems_in(text, tolerate=())

    assert found("next: dfr admin resync to rebuild the baseline") == [
        "'dfr admin resync': one of the arguments --tables --all is required"]
    assert found("then dfr admin resync --tables; or add it") == [
        "'dfr admin resync --tables': argument --tables: expected one argument"]
    # A person's command runs without its confirmation: it shows what it changes and asks (S4).
    assert found("Follow the runbook: dfr admin checkpoint reset --all --to oldest --accept-stream-replaced.") == []
    # rollback --apply asks in a terminal (rank 9 of the 2026-12-09 CLI benchmark): only its --reason is missing.
    assert found("Restore them with dfr rollback --apply, or pass --force.") == [
        "'dfr rollback --apply': rollback --apply needs --reason"]
    assert found("fix the cause, then dfr admin dlq replay or purge") == [
        "'dfr admin dlq replay': needs one of --id, --table, --all"]
    assert found("Run `dfr init` first.") == ["`dfr init` between backticks"]
    assert found("dfr verify --tables <table> shows the error") == [
        "'dfr verify --tables <table>' leaves <table> to fill in"]
    assert "unknown command snapshot" in found("next: dfr snapshot --all")[0]
    assert found("see dfr tables --all") == ["'dfr tables --all': an old name: dfr tables is now dfr status --tables"]
    # An old name is read with its new command's options: a wrong one is not cut off as prose.
    assert command_words("tables --all, then") == ["tables", "--all"]
    assert command_words("password set target now") == ["password", "set", "target"]
    assert command_words("password is set") == ["password"]
    assert "unrecognized arguments: --bogus" in found("see dfr tables --bogus")[0]
    assert found("would it start? dfr run --check") == [
        "'dfr run --check': dfr run --check is the machine's (with --json): a person runs dfr check"]


def test_a_command_for_a_person_carries_no_confirmation() -> None:
    """S4, the with-yes check: --yes and state unfreeze --yes only on a confirmed command (a
    script's line, a non-terminal preview's next:), which still needs its --reason. rollback
    --apply without --yes is a person's command since it asks in a terminal (rank 9 of the
    2026-12-09 CLI benchmark); with --yes it is a script's."""
    carries = ": for a person it asks instead (Command.confirmed only for a script's or a preview's line)"
    resync = dfr("admin", "resync", "--all", "--yes")
    assert problems([resync], tolerate=()) == [f"'dfr admin resync --all --yes': carries --yes{carries}"]
    assert problems([replace(resync, confirmed=True)], tolerate=()) == []
    assert problems([dfr("admin", "resync", "--all")], tolerate=()) == []
    assert problems([resync], tolerate=[("with-yes", "dfr admin resync")]) == []
    assert problems([resync], tolerate=[("old-names", "dfr admin resync")]) != []
    assert problems_in("then dfr admin dlq replay --id 3", tolerate=()) == []
    assert problems_in("then dfr admin transactions ack --all --yes", tolerate=()) == [
        f"'dfr admin transactions ack --all --yes': carries --yes{carries}"]
    rollback = dfr("rollback", "--apply", "--reason", "<why you roll back>")
    assert problems([rollback], tolerate=()) == []
    assert problems([replace(rollback, confirmed=True)], tolerate=()) == []
    scripted = dfr("rollback", "--apply", "--reason", "<why you roll back>", "--yes")
    assert problems([scripted], tolerate=()) == [f"{scripted.text!r}: carries --yes{carries}"]
    assert problems([replace(scripted, confirmed=True)], tolerate=()) == []
    assert problems([Command("dfr rollback --apply", confirmed=True)], tolerate=()) == [
        "'dfr rollback --apply': rollback --apply needs --reason"]
    unfreeze = dfr("admin", "state", "unfreeze", "--yes")
    assert problems([replace(unfreeze, confirmed=True)], tolerate=()) == [
        "'dfr admin state unfreeze --yes': admin state unfreeze --yes needs --reason"]
    # The reason is the command's own rule: a tolerated --yes still needs it.
    assert problems([unfreeze], tolerate=[("with-yes", "dfr admin state unfreeze")]) == [
        "'dfr admin state unfreeze --yes': admin state unfreeze --yes needs --reason"]
    assert problems([dfr("admin", "state", "unfreeze")], tolerate=()) == []
    run = Command("cd ~/dfr-setup && ./dfr-run teardown --yes", "admin shell")
    assert problems([run], tolerate=()) == [f"{run.text!r}: carries --yes: for a person dfr-run asks instead "
                                            "(Command.confirmed only for a script's line)"]
    assert problems([replace(run, confirmed=True)], tolerate=()) == []


def test_a_printed_command_uses_the_new_names() -> None:
    """S7, the old-names check: a rewrite with a notice is an old name; a bare noun's hidden action
    and the machine's dfr service VERB print no notice and pass."""
    assert problems([dfr("tables")], tolerate=()) == [
        "'dfr tables': an old name: dfr tables is now dfr status --tables"]
    assert problems([dfr("status", "--tables")], tolerate=()) == []
    assert problems([dfr("admin", "dlq")], tolerate=()) == []
    assert problems([dfr("admin", "transactions"), dfr("admin", "checkpoint")], tolerate=()) == []
    assert problems([dfr("restart")], tolerate=()) == [
        "'dfr restart': an old name: dfr restart is now dfr start (it restarts replication if it is on)"]
    assert problems([dfr("config", "add", "tables.exclude=app.x")], tolerate=()) == [
        "'dfr config add tables.exclude=app.x': an old name: dfr config add KEY=ITEM is now dfr config set KEY+=ITEM"]
    assert problems([dfr("service", "start")], tolerate=()) == []
    assert problems([dfr("tables")], tolerate=[("old-names", "dfr tables")]) == []


def test_a_person_runs_dfr_check_and_a_read_only_shell_only_reads() -> None:
    """S40, the run-check check; S39, the shell-write check (runnable.reads_only)."""
    assert problems([dfr("run", "--check")], tolerate=()) == [
        "'dfr run --check': dfr run --check is the machine's (with --json): a person runs dfr check"]
    assert problems([dfr("run", "--check", "--json"), dfr("check")], tolerate=()) == []
    index = "CREATE INDEX ASYNC i ON a.t (c)"
    assert problems([Command(f'dfr shell dsql -c "{index}"')], tolerate=()) == [
        f"'dfr shell dsql -c \"{index}\"': the read-only shell refuses {index!r}: it needs --write"]
    assert problems([Command(f'dfr shell dsql --write -c "{index}"')], tolerate=()) == []
    assert problems([Command('dfr shell target -c "SELECT 1"'), runnable.shell_sql("SELECT 1", on="dsql")],
                    tolerate=()) == []
    assert problems([Command(f'dfr shell dsql -c "{index}"')], tolerate=[("shell-write", "dfr shell dsql")]) == []


def test_the_drill_is_a_usage_error_that_names_the_dry_run() -> None:
    """S44: dfr rollback --drill has no alias; printed, it fails unless a module's data file still
    tolerates it (removed dfr rollback --drill; none does after step 3)."""
    found = problems([dfr("rollback", "--drill")], tolerate=())
    assert len(found) == 1 and "dfr rollback --dry-run" in found[0], found
    assert problems([dfr("rollback", "--dry-run")], tolerate=()) == []
    assert problems([dfr("rollback", "--drill")], tolerate=[("removed", "dfr rollback --drill")]) == []
    assert problems([dfr("rollback", "--drill")], tolerate=[("with-yes", "dfr rollback --drill")]) == found


def _options(*path: str) -> set[str]:
    from dsql_fallback_replicator.cli.main import build_parser

    from .runnable_checks import _subcommands

    parser = build_parser()
    for word in path:
        parser = (_subcommands(parser) or {})[word]
    return set(parser._option_string_actions)


def test_the_parser_test_reads_commands_out_of_prose() -> None:
    def commands(text: str) -> list[str]:
        return [command for command, _ in printed_commands(text)]

    assert commands("dfr verify --tables app.big shows the error") == ["dfr verify --tables app.big"]
    assert commands("fix it, then dfr run --reset-crash-limit and dfr start; logs: "
                    "dfr logs --since '2026-11-27 10:00:00 UTC'") == [
        "dfr run --reset-crash-limit", "dfr start", "dfr logs --since '2026-11-27 10:00:00 UTC'"]
    assert commands('dfr rollback --apply --reason "finish the rollback" before the application writes') == [
        "dfr rollback --apply --reason 'finish the rollback'"]
    assert commands("dfr setup sql prints its grants (dfr tables lists them).") == ["dfr setup sql", "dfr tables"]
    assert commands("next: dfr admin dlq replay --id 3, then dfr status") == [
        "dfr admin dlq replay --id 3", "dfr status"]
    assert commands("dfr configure > config.yaml, then sudo install -o root -g dfr config.yaml /etc/x.yaml") == [
        "dfr configure"]


def test_status_actions_run_once_filled_in() -> None:
    doc = {"tables": {"unmapped_new_tables": ["app.new"], "columns_not_replicated": {"app.orders": ["note"]}},
           "verify": {"mismatching_tables": ["app.a"], "failing_tables": {"app.b": "boom"}},
           "sentinel_detail": "3 consecutive fatal exits, the last at 2026-11-27 10:00:00 UTC: boom"}
    for code in health.ACTIONS:
        assert problems_in(health.action_for(code, doc) or "") == [], code


def test_the_stream_replaced_recovery_is_one_text() -> None:
    steps = rebuild_after_stream_replaced().split(", then ")
    assert steps == ["dfr admin checkpoint reset --all --to oldest --accept-stream-replaced", "dfr start",
                     "dfr admin resync --all"]
    assert [c.text for c in rebuild_after_stream_replaced_commands()] == steps
    assert runnable.joined(rebuild_after_stream_replaced_commands()) == rebuild_after_stream_replaced()
    assert problems_in(rebuild_after_stream_replaced(), tolerate=()) == []
    assert problems(rebuild_after_stream_replaced_commands(), tolerate=()) == []
    runbook = (SOURCE.parents[1] / "docs" / "runbook.md").read_text(encoding="utf-8")
    section = runbook.split("### (f) CDC stream FAILED", 1)[1].split("\n### ", 1)[0]
    assert all(step in section for step in steps), section


# ----------------------------------------------------------------------------- the runtime checks catch each class

def test_problems_catches_each_class() -> None:
    assert problems([dfr("status"), dfr("verify", "--tables", "app.t"), dfr("start"), dfr("logs", "--errors"),
                     dfr("logs", "--grep", "x", "--since", "today"), dfr("logs", "--activity"),
                     aws("dsql", "get-stream", "--identifier", "x", region="ap-northeast-2"),
                     Command('dfr rollback --apply --reason "<why you roll back>"', confirmed=True)],
                    tolerate=()) == []
    assert problems([Command("dfr admin dlq")], here=None, tolerate=()) == []
    cases = {
        "a backtick or a newline": Command.__new__(Command),
        "unknown command snapshot": dfr("snapshot"),
        "carries --yes": dfr("admin", "resync", "--all", "--yes"),
        "rollback --apply needs --reason": Command("dfr rollback --apply", confirmed=True),
        "an old name": dfr("tables"),
        "a person runs dfr check": dfr("run", "--check"),
        "it needs --write": Command('dfr shell dsql -c "DROP TABLE a.t"'),
        "an aws command without --region": Command("aws rds describe-db-clusters", "admin shell"),
        "aws commands run in the admin shell": Command("aws rds describe-db-clusters --region r"),
        "leaves <table> to fill in": dfr("verify", "--tables", "<table>"),
        "dfr runs on the host": Command("dfr status", "admin shell"),
        "expected one argument": dfr("logs", "--since"),     # logs is the parser's (1b)
        "dfr-fetch and dfr-run are in the admin shell": Command("cd ~/dfr-setup && ./dfr-fetch clone"),
        "dfr-run asks instead": Command("cd ~/dfr-setup && ./dfr-run prepare --yes", "admin shell"),
        "without dfr": Command("admin dlq"),
        "go through dfr": Command("systemctl restart dsql-fallback-replicator"),
    }
    object.__setattr__(cases["a backtick or a newline"], "text", "dfr `status`")
    object.__setattr__(cases["a backtick or a newline"], "where", "host")
    object.__setattr__(cases["a backtick or a newline"], "confirmed", False)
    for expected, command in cases.items():
        found = problems([command], tolerate=())
        assert len(found) == 1 and expected in found[0], (expected, found)
    assert problems([dfr("verify", "--tables", "<t>")], known_placeholders=["<t>"]) == []
    assert problems([dfr("start", "--now")]) != []          # start takes no such option
    assert problems([dfr("logs", "--vacuum-size=1G")], tolerate=()) != []    # not one the wrapper passes on


def test_rendered_problems_catches_each_class() -> None:
    good = "\n".join(["init failed: 1 item blocks it", "  ✗ lag   run is not running", "        → start it:",
                      "    dfr start", "next: then check:", "    dfr status", "then: [admin shell]:",
                      "    cd ~/dfr-setup && ./dfr-fetch clone"])
    assert rendered_problems(good) == []
    cases = {
        "shares the line with next:": "next: dfr start",
        "more than 76": "next: run:\n    dfr verify --tables " + ",".join(f"app.t{n}" for n in range(12)) + " x",
        "no line at indent 6 follows": "next: run:\n    dfr verify \\\nMore: x",
        "has no command below it": "next: run it:\nMore: dfr init --verbose",
        "unknown command snapshot": "  → run:\n    dfr snapshot",
        "dfr runs on the host": "then: [admin shell] there:\n    dfr status",
        "a backtick": "next: run:\n    `dfr status`",
        "asks, but is not the last line of its block": "next: run:\n    dfr start\n    dfr status",
    }
    for expected, text in cases.items():
        found = rendered_problems(text)
        assert any(expected in problem for problem in found), (expected, found)
    # A wrapped command and a wrapped note read whole (the reset asks: the last of its block).
    wrapped = ("next: look, then try the conversion before 2026-12-08 04:58 UTC\n(in 6d 23h):\n"
               "    dfr status\n"
               "    dfr admin checkpoint reset --all --to oldest --accept-stream-replaced \\\n      --verbose")
    assert rendered_problems(wrapped, tolerate=()) == []
    assert rendered_problems("\x1b[31mnext:\x1b[0m run:\n    dfr status") == []
    # The non-terminal preview's next: (prompt.confirmed_note) carries the flag; any other does not.
    preview = ("dry run: nothing changed; 2 dead letters\nnext: replay them, confirmed:\n"
               "    dfr admin dlq replay --all --yes")
    assert rendered_problems(preview, tolerate=()) == []
    found = rendered_problems(preview.replace(", confirmed:", ":"), tolerate=())
    assert len(found) == 1 and "carries --yes" in found[0], found
    assert rendered_problems(preview.replace(", confirmed:", " once it is confirmed:"), tolerate=()) == found
    wrapped_note = preview.replace("replay them, confirmed:", "replay them although 2 checks fail,\nconfirmed:")
    assert rendered_problems(wrapped_note, tolerate=()) == []
    # A dry run's screen (no terminal, G04-prepare-dry-run): its next: is the --yes form whatever
    # its label says; dfr-run's names the Region and account there instead of the word.
    dry = ("\x1b[1mdry run\x1b[m: nothing changed (no terminal to ask in)\n  Kinesis stream   dfr-cdc\n\n"
           "next: [admin shell] create them in ap-northeast-2, account 111122223333:\n"
           "    cd ~/dfr-setup && ./dfr-run prepare --yes")
    assert rendered_problems(dry, tolerate=()) == []
    assert rendered_problems(dry.replace(" (no terminal to ask in)", "; 1 stream"), tolerate=()) != []
    assert rendered_problems(dry.split("\n", 1)[1], tolerate=()) != []
    # A refusal's fix without a note (output.command_lines): the word alone after the label and its tag.
    alone = "next: confirmed:\n    dfr admin dlq replay --all --yes"
    assert rendered_problems(alone, tolerate=()) == []
    assert rendered_problems(alone.replace("next:", "next: [host]"), tolerate=()) == []
    assert rendered_problems(alone.replace("next:", "  → [host]\n       "), tolerate=()) == []
    for person in ("next: not confirmed:", "next: [host] once confirmed:", "next: [host]confirmed:"):
        assert rendered_problems(alone.replace("next: confirmed:", person), tolerate=()) == found, person
    # strict_width (§8.8): every line, not only the commands'.
    long = "init failed: " + "x " * 40 + "\nnext: run:\n    dfr status"
    assert rendered_problems(long) == []
    assert [p for p in rendered_problems(long, strict_width=True) if "more than 76" in p] != []
    assert rendered_problems("arn:" + "a" * 90 + "\nnext: run:\n    dfr status", strict_width=True) == []


def test_printed_problems_catches_each_class() -> None:
    from .runnable_checks import printed_problems

    good = "\n".join(runnable.admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2"))
    assert printed_problems(good) == []
    arn = "  arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-0123456789abcdef-AbCdEf-and-more"
    assert printed_problems(arn) == []                      # one word with its indent
    cases = {
        "more than 76": "x " * 40,
        "a raw tab": "  ✓ done\tnow",
        "no space before the backslash": "aws ssm wait\\\n  --instance-id i",
        "goes on, but nothing follows": "aws ssm wait \\",
        "goes on without ' \\'": "aws ssm wait command-executed\n  --instance-id i",
    }
    for expected, text in cases.items():
        found = printed_problems(text)
        assert any(expected in problem for problem in found), (expected, found)
    assert printed_problems("  ✓ clone created\n    its writer is app-fallback-1") == []      # prose, not a command


def test_the_bootstrap_block_fits_72_columns() -> None:
    """BLOCK_WIDTH: dfr alone and dfr configure print the blocks at the commands' indent of 4,
    within 76 (H15); test_fetch_scripts checks every form, the longest names too. The staging name
    (a stem of 27) is the one the review of the first-failure change found: its run line, broken
    after the &&, was 73 with its backslash (dfr alone printed it at 77)."""
    from .runnable_checks import printed_problems

    long = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production.yaml"
    staging = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-staging.yaml"
    for config in (None, "/etc/dsql-fallback-replicator/rehearsal.yaml", staging, long):
        for lines in [*(runnable.admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2", form, config)
                        for form in runnable.FETCH_FORMS),
                      runnable.admin_shell_tools("i-0123456789abcdef0", "ap-northeast-2", config)]:
            assert max(len(line) for line in lines) <= runnable.BLOCK_WIDTH == 72, lines
            assert printed_problems("\n".join(lines)) == [], lines


@pytest.mark.parametrize("form", ("prepare", "clone", "stream", "teardown", "tools"))
def test_every_block_fits_72_columns_for_a_rehearsal_stem_up_to_48(form: str) -> None:
    """Every rehearsal stem of 1 to 48 characters, every form and the tools-only block: each line
    with more than one word (the F= line, a path, is one) is within BLOCK_WIDTH. The limit: from a
    stem of 49 the script's name alone with its ``&& \\`` or ``; then`` passes 72, as the block
    before the first-failure change did from 39. No line starts with an operator (H15): the
    clone's, the stream's and the teardown's ``./dfr-run FORM`` after the tools (batch C) goes on a
    line of its own after a ``&& \\``."""
    from .runnable_checks import printed_problems

    for size in range(1, 49):
        config = f"/etc/dsql-fallback-replicator/{'r' * size}.yaml"
        lines = (runnable.admin_shell_tools("i-0123456789abcdef0", "ap-northeast-2", config) if form == "tools"
                 else runnable.admin_shell_setup("i-0123456789abcdef0", "ap-northeast-2", form, config))
        assert [line for line in lines if len(line) > runnable.BLOCK_WIDTH
                and len(line.strip().removesuffix(" \\").split()) > 1] == [], (size, lines)
        assert not [line for line in lines if line.lstrip().startswith(("&&", "||", "|"))], (size, lines)
        assert printed_problems("\n".join(lines)) == [], (size, lines)
        if form in ("clone", "stream", "teardown"):
            assert _joined_tail(lines, 2).split("\n")[0].endswith(f"&& ./dfr-run {form}-{'r' * size}"), (size, lines)


def _joined_tail(lines: list[str], count: int) -> str:
    """The last ``count`` commands of a block, each joined back from its wrapped lines."""
    commands: list[str] = []
    for line in lines:
        if commands and commands[-1].endswith(" \\"):
            commands[-1] = commands[-1].removesuffix(" \\") + " " + line.strip()
        else:
            commands.append(line)
    return "\n".join(commands[-count:])


# The blocks' last line, for a script that did not come whole (the 2026-12-07 hands-on test).
NOTHING_LINE = 'else echo "${W:-stopped: no whole script came from the host}"; false; fi'


def test_the_bootstrap_block_ends_in_dfr_run_and_the_tools_block_writes_only_the_tools() -> None:
    """S24, §4.3: the block's last if, which hands a whole script to dfr-run; S35: the tools-only
    block's, which only writes the tools. The preparation is dfr-prepare.sh since the 2026-12-07
    hands-on test. Since that test the block stops at its first failure: the copy saved before
    goes first, the fetch is one if on send-command, and the last if runs only a whole script.
    Since the packed transport (benchmark rank 15) the host prints it --packed (the tools-only
    block's words are setup tools, a machine's), the block says first when gunzip is missing,
    and saves only what unpacks whole (S=, gunzip's status alone); the tools-2 branch of M1 is
    gone (a block newer than its host is refused, P6). Since the benchmark review of 2026-12-09
    (rank 12 (2), quick win 14) the fetch's if first tests for the replicator's directory: pasted on
    the host, the block says so and asks AWS nothing; its first line, 72 columns, is the longest
    (at the commands' indent of 4, 76; the gunzip check is 71). Since other34 of that benchmark the
    blocks of the forms that call aws dsql (PROBE_FORMS) ask the AWS CLI for create-stream first,
    with no request: an older CLI is said before the fetch, in two lines. Since the 2026-12-18
    redesign (canonical 2) both refusals are kept in W (emptied on the block's second line, so a
    second paste never says an old one) and said once, as the last line's line 1 in place of
    NOTHING_CAME. Since the 2026-12-19 retest (problems 18 and 22) a live line stands on a
    terminal's stderr while the host runs it (BLOCK_WAIT, erased after the wait), and expired credentials at send-command are
    said in plain words (EXPIRED, in W), its error kept in dfr-fetch.err; another error is
    printed in 76 columns: 31 lines. Since the review of 2026-12-19 send-command's error goes to
    dfr-fetch.err through 2>|, so a second paste in a zsh with noclobber set still calls AWS."""
    setup = runnable.admin_shell_setup("i-0abc1234def567890", "us-east-1")
    probe = ["elif ! aws dsql create-stream \\", "  --generate-cli-skeleton > /dev/null 2>&1; then",
             # An older CLI, or none (the review of batch D, D-UX-11).
             '  W="refused: this AWS CLI has no aws dsql create-stream; update it"']
    assert setup[0] == "mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh"
    assert setup[1] == "I=i-0abc1234def567890 R=us-east-1 W="
    assert setup[2] == runnable.GUNZIP_CHECK == 'command -v gunzip > /dev/null || echo "gunzip is missing: install gzip"'
    assert setup[3:9] == ["if [ -d /opt/dsql-fallback-replicator ]; then",
                         '  W="refused: this is the replicator host; paste it in the admin shell"',
                         *probe, "elif C=$(aws ssm send-command --region $R --instance-ids $I \\"]
    live = "  L='  ◌ getting the prepare script from the host, up to 1m 40s'"
    assert setup[11:16] == ["  --query Command.CommandId --output text 2>| dfr-fetch.err); then", live,
                            "  [ -t 2 ] && printf '%s\\r' \"$L\" >&2",
                            "  aws ssm wait command-executed --region $R --command-id $C \\",
                            "    --instance-id $I 2> /dev/null; [ -t 2 ] && printf '\\033[K' >&2"]
    assert runnable.BLOCK_WAIT.format("prepare script") in live
    assert setup[-9:-1] == ["  S=$(printf '%s\\n' \"$O\" | base64 --decode 2> /dev/null |",
                            "    gunzip -c 2> /dev/null) && printf '%s\\n' \"$S\" > dfr-prepare.sh",
                            "elif grep -qE 'xpiredToken|has expired' dfr-fetch.err; then",
                            f'  W="{runnable.EXPIRED}"', "else fold -s -w 76 dfr-fetch.err",
                            "fi", "if grep -qs 'dfr-end$' dfr-prepare.sh; then",
                            "  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local"]
    assert setup[-1] == NOTHING_LINE
    assert runnable.NOTHING_CAME in NOTHING_LINE
    assert "    --output text) &&" in setup and runnable.EXPIRED == "refused: this shell's AWS credentials expired; renew them"
    assert len(setup) == 31 and not any(line.startswith("sed ") for line in setup)
    assert max(len(line) for line in setup) == 72 == runnable.BLOCK_WIDTH and "dfr-tools 2" not in "\n".join(setup)
    assert "  --parameters 'commands=[\"/usr/local/bin/dfr setup --packed\"]' \\" in setup
    tools = runnable.admin_shell_tools("i-0abc1234def567890", "us-east-1")
    # The same fetch, of dfr setup tools: its line is no preparation (the review of V1-V7, F1); it
    # calls no aws dsql, so no probe.
    unprobed = [line for line in setup if line not in probe]
    sent = unprobed.index("  --parameters 'commands=[\"/usr/local/bin/dfr setup --packed\"]' \\")
    assert tools[sent] == "  --parameters 'commands=[\"/usr/local/bin/dfr setup tools --packed\"]' \\"
    said = unprobed.index(live)
    assert tools[said] == "  L='  ◌ getting the tools from the host, up to 1m 40s'"
    assert tools == [*unprobed[:sent], tools[sent], *unprobed[sent + 1:said], tools[said], *unprobed[said + 1:-2],
                     "  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh", NOTHING_LINE]
    rehearsal_tools = runnable.admin_shell_tools(None, None, "/etc/dsql-fallback-replicator/rehearsal.yaml")
    assert '  --parameters "commands=[\\"sudo -u dfr $B $F setup tools --packed\\"]" \\' in rehearsal_tools
    assert max(len(line) for line in [*tools, *rehearsal_tools]) <= runnable.BLOCK_WIDTH
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    block = runnable.admin_shell_setup(None, None, "prepare", rehearsal)
    assert block[0] == "mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare-rehearsal.sh"
    # Too long for one line, the copy's run breaks after its && (./dfr-run keeps its name).
    assert block[-4:] == ["if grep -qs 'dfr-end$' dfr-prepare-rehearsal.sh; then",
                          "  DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh && \\",
                          "    ./dfr-run prepare-rehearsal --local", NOTHING_LINE]
    assert _joined_tail(block, 2) == (
        "  DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh && ./dfr-run prepare-rehearsal --local\n" + NOTHING_LINE)
    assert '  --parameters "commands=[\\"sudo -u dfr $B $F setup --packed\\"]" \\' in block
    assert runnable.admin_shell_tools(None, None, rehearsal)[-2:] == [
        "  DFR_TOOLS_ONLY=yes bash dfr-prepare-rehearsal.sh", NOTHING_LINE]
    assert "F=/etc/dsql-fallback-replicator/rehearsal.yaml" in runnable.admin_shell_tools(None, None, rehearsal)
    # Another form's block (what dfr setup FORM prints on the host's terminal) is the tools-only
    # block, its last if running ./dfr-run FORM after the tools, which fetches a fresh copy: no
    # --local, and an empty machine has the tools it runs with (benchmark rank 7 (b), batch C).
    for form in ("clone", "stream", "teardown"):
        block = runnable.admin_shell_setup("i-0abc1234def567890", "us-east-1", form)
        asks = form in runnable.PROBE_FORMS
        assert asks == (form != "clone")
        assert block == runnable.admin_shell_tools("i-0abc1234def567890", "us-east-1", then=f"./dfr-run {form}",
                                                   probe=asks)
        fetched = [*tools[:5], *(probe if asks else []), *tools[5:-2]]
        assert block == [*fetched, f"  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run {form}", NOTHING_LINE]
        assert "--local" not in "\n".join(block) and "awk" not in "\n".join(block)
    staging = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-staging.yaml"
    assert runnable.admin_shell_setup(None, None, "teardown", staging)[-5:] == [
        "if grep -qs 'dfr-end$' dfr-prepare-rehearsal-ecommerce-staging.sh; then", "  DFR_TOOLS_ONLY=yes bash \\",
        "    dfr-prepare-rehearsal-ecommerce-staging.sh && \\", "    ./dfr-run teardown-rehearsal-ecommerce-staging",
        NOTHING_LINE]
    assert "I=<instance-id> R=<region> W=" in runnable.admin_shell_tools(None, None)


def test_after_config_change_names_runnable_commands() -> None:
    for init_section in (True, False):
        for phase in ("active", "stopped", "never"):
            for started in (True, False):
                note, commands = after_config_change(init_section=init_section, phase=phase,  # type: ignore[arg-type]
                                                     started=started)
                assert note and problems(commands, tolerate=()) == [], (init_section, phase, started)
                assert len(commands) == 1 and commands[0].text in ("dfr start", "dfr check")


def test_the_commands_of_step_1b_parse() -> None:
    """The parser has the registry's top-level commands; the old ones parse as aliases."""
    assert {leaf.path[0] for leaf in surface.LEAVES if leaf.path} <= parser_commands()
    assert problems([runnable.return_to_dsql_steps(unfrozen_at="2026-12-05T10:00:00Z")[0], dfr("teardown"),
                     dfr("config"), dfr("stop", "--disable"), dfr("check")], tolerate=()) == []
    assert problems([dfr("config", "check", "config.yaml")], tolerate=()) == [
        "'dfr config check config.yaml': an old name: dfr config check FILE is now dfr config --file FILE"]
    assert problems(runnable.return_to_dsql_steps(unfrozen_at=None), tolerate=()) == []
    assert "--reason" in _options("admin", "state", "unfreeze")


# ----------------------------------------------------------------------------- the helpers of §2.1.1

def test_a_command_is_one_line_without_backticks() -> None:
    assert Command("dfr status") == Command("dfr status", "host")
    for bad in ("dfr status\ndfr start", "`dfr status`", ""):
        with pytest.raises(ValueError):
            Command(bad)
    with pytest.raises(ValueError):
        Command("dfr status", "laptop")  # type: ignore[arg-type]


def test_dfr_quotes_only_the_words_that_need_it() -> None:
    assert dfr("verify", "--tables", "app.a,app.b").text == "dfr verify --tables app.a,app.b"
    assert dfr("rollback", "--apply", "--reason", "<why you roll back>").text == \
        'dfr rollback --apply --reason "<why you roll back>"'
    assert dfr("rollback", "--apply", "--reason", "it's down").text == 'dfr rollback --apply --reason "it\'s down"'
    assert dfr("x", 'say "$HOME"').text == "dfr x 'say \"$HOME\"'"
    assert dfr("x", "").text == "dfr x ''"
    with pytest.raises(ValueError):
        dfr()


def test_aws_commands_are_for_the_admin_shell_and_name_their_region() -> None:
    command = aws("dsql", "get-stream", "--identifier", "abc", region="ap-northeast-2")
    assert command == Command("aws dsql get-stream --identifier abc --region ap-northeast-2", "admin shell")
    assert aws("kinesis", "describe-stream-summary", "--query", "StreamDescriptionSummary.StreamStatus",
               region="us-east-1").text.endswith("--region us-east-1")
    with pytest.raises(ValueError):
        aws("dsql", "get-stream", region="")
    assert problems([command]) == []


def test_shell_sql_puts_the_statement_in_double_quotes() -> None:
    assert runnable.shell_sql("SELECT 1").text == 'dfr shell target -c "SELECT 1"'
    assert runnable.shell_sql("SELECT pg_drop_replication_slot('dms_slot')", write=True).text == \
        "dfr shell target --write -c \"SELECT pg_drop_replication_slot('dms_slot')\""
    assert runnable.shell_sql("SELECT 1", on="dsql").text == 'dfr shell dsql -c "SELECT 1"'
    for statement in ('SELECT "x"', "SELECT $1", "SELECT `x`", "SELECT 1;\nSELECT 2"):
        with pytest.raises(ValueError):
            runnable.shell_sql(statement)
    assert runnable.shell_sql("SELECT 1", on="dsql", write=True).text == 'dfr shell dsql --write -c "SELECT 1"'
    assert problems([runnable.shell_sql("SELECT 1", write=True), runnable.shell_sql("SELECT 1", on="dsql")],
                    tolerate=()) == []


def test_a_read_only_shell_line_only_reads_and_a_write_carries_write() -> None:
    """S39: the read-only shell refuses a write (DSQL: BEGIN READ ONLY), so a builder of one refuses
    a statement reads_only does not pass; with write=True it prints --write, DSQL's too (S23)."""
    index = "CREATE INDEX ASYNC dfr_orders_id ON app.o (id)"
    with pytest.raises(ValueError, match="write=True"):
        runnable.shell_sql(index, on="dsql")
    assert runnable.shell_sql(index, on="dsql", write=True).text == f'dfr shell dsql --write -c "{index}"'
    assert "--write" not in runnable.shell_sql("SELECT count(*) FROM app.o", on="dsql").text
    for statement in ("CALL mysql.rds_set_configuration('binlog retention hours', 24)",
                      "SELECT pg_drop_replication_slot('dms_slot')", "INSERT INTO a.t VALUES (1)"):
        with pytest.raises(ValueError):
            runnable.shell_sql(statement)
        assert problems([runnable.shell_sql(statement, write=True)], tolerate=()) == []
    for statement in ("SELECT 1", "WITH x AS (SELECT 1) SELECT * FROM x", "EXPLAIN SELECT 1", "SHOW tables"):
        assert problems([runnable.shell_sql(statement, on="dsql")], tolerate=()) == [], statement


def test_start_logs_and_init_commands() -> None:
    def texts(commands: tuple[Command, ...]) -> list[str]:
        return [c.text for c in commands]

    # S8: restart is the start of a running run; S30: the start clears the crash-loop sentinel itself.
    assert texts(runnable.start_commands()) == ["dfr start"]
    assert runnable.logs_command().text == "dfr logs"
    assert runnable.logs_command(errors=True).text == "dfr logs --errors"
    assert runnable.logs_command(since="2026-11-27 10:00:00 UTC", errors=True).text == \
        "dfr logs --errors --since '2026-11-27 10:00:00 UTC'"
    assert runnable.logs_command(since="2026-11-27 10:00:00 UTC").text == "dfr logs --since '2026-11-27 10:00:00 UTC'"
    # S28: dfr init before and after the start; in a terminal it asks the migration question.
    assert runnable.init_command().text == "dfr init"
    # O4: the old forms are gone (start's sentinel and verb, init's started, service(), logs()).
    for gone in ("return_to_dsql_commands", "service", "logs"):
        assert not hasattr(runnable, gone), gone
    every = [*runnable.start_commands(), runnable.logs_command(since="10:00", errors=True),
             runnable.init_command(), runnable.check_command()]
    assert problems(every, tolerate=()) == []


_BEFORE = "replication uses it when it starts, on the cut over day; to see what the checks say now"


# S29: one command whatever the unit's state; nothing printed before the first start starts replication.
# The notes in plain words (the 2026-12-07 output review, CFG-SET-3), as the 2026-12-18 redesign says
# them (G02-running-config-changed, G03-configure-edit-change-written): what to do, whether or not the
# change is in a section init checks; dfr start's own screen says what it checks.
@pytest.mark.parametrize(("init_section", "phase", "started", "note", "commands"), [
    (True, "active", True, "restart replication to apply it", ["dfr start"]),
    (True, "stopped", True, "start replication to apply it", ["dfr start"]),
    (True, "stopped", False, _BEFORE, ["dfr check"]),
    (True, "never", False, _BEFORE, ["dfr check"]),
    (False, "active", True, "restart replication to apply it", ["dfr start"]),
    (False, "stopped", True, "start replication to apply it", ["dfr start"]),
    (False, "never", False, _BEFORE, ["dfr check"]),
])
def test_after_a_configuration_change(init_section: bool, phase: str, started: bool, note: str,
                                      commands: list[str]) -> None:
    got = after_config_change(init_section=init_section, phase=phase, started=started)  # type: ignore[arg-type]
    assert (got[0], [c.text for c in got[1]]) == (note, commands)


def test_the_one_recipe_for_returning_to_dsql() -> None:
    """Each step asks in a terminal (S4): no --yes, and unfreeze asks for its reason."""
    frozen = runnable.return_to_dsql_steps(unfrozen_at=None)
    assert [c.text for c in frozen] == ["dfr admin state reset", "dfr admin state unfreeze"]
    unfrozen = runnable.return_to_dsql_steps(unfrozen_at="2026-12-05T10:00:00Z")
    assert [c.text for c in unfrozen] == [
        "dfr config set baseline.mode=snapshot baseline.start=at-timestamp baseline.cutover_at=2026-12-05T10:00:00Z",
        "dfr init", "dfr start", "dfr admin resync --all", "dfr verify"]
    assert problems([*frozen, *unfrozen], tolerate=()) == []


def test_the_admin_shell_commands_name_the_forms_and_the_rehearsal() -> None:
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    assert runnable.FETCH_FORMS == ("prepare", "clone", "access", "stream", "teardown")
    assert runnable.FETCH_ALIASES == {"setup": "prepare"}            # the admin shell's tools only
    assert runnable.fetch_command("clone") == Command("cd ~/dfr-setup && ./dfr-fetch clone", "admin shell")
    assert runnable.fetch_command("prepare").text == "cd ~/dfr-setup && ./dfr-fetch prepare"
    assert runnable.fetch_command("clone", rehearsal).text == "cd ~/dfr-setup && ./dfr-fetch-rehearsal clone"
    assert runnable.fetch_command("clone", runnable.HOST_CONFIG).text == "cd ~/dfr-setup && ./dfr-fetch clone"
    assert runnable.run_command("prepare").text == "cd ~/dfr-setup && ./dfr-run prepare"
    assert runnable.run_command("clone", rehearsal, env=["CUTOVER_AT=2026-12-01T04:59:00Z"]) == Command(
        "cd ~/dfr-setup && CUTOVER_AT=2026-12-01T04:59:00Z ./dfr-run clone-rehearsal", "admin shell")
    assert runnable.run_command("teardown", env=["TEARDOWN=yes", "SG=<security-group-id>"]).text == \
        'cd ~/dfr-setup && TEARDOWN=yes SG="<security-group-id>" ./dfr-run teardown'
    # The names are the ones script_names gives the script and its log.
    for form in ("prepare", "clone", "access", "stream", "teardown"):
        for config in (None, rehearsal):
            name = runnable.run_command(form, config).text.rsplit("./dfr-run ", 1)[1]
            assert runnable.script_names(form, config) == (f"dfr-{name}.sh", f"{name}.log")
    # The old names are no form the tool prints: aws (the host's), setup (the admin shell's alias).
    for bad in ("alarms", "sql", "aws", "setup"):
        with pytest.raises(ValueError):
            runnable.fetch_command(bad)
        with pytest.raises(ValueError):
            runnable.run_command(bad)
        with pytest.raises(ValueError):
            runnable.script_names(bad, None)
    with pytest.raises(ValueError):
        runnable.run_command("clone", env=["lower=x"])
    assert problems([runnable.fetch_command("stream"), runnable.run_command("stream")], tolerate=()) == []
    # S24: --yes is a script's line (confirmed); --local the copy already fetched.
    assert runnable.run_command("teardown", env=["TEARDOWN=yes"], yes=True) == Command(
        "cd ~/dfr-setup && TEARDOWN=yes ./dfr-run teardown --yes", "admin shell", confirmed=True)
    assert runnable.run_command("prepare", local=True) == Command("cd ~/dfr-setup && ./dfr-run prepare --local",
                                                                  "admin shell")
    assert runnable.run_command("clone", rehearsal, yes=True, local=True).text == \
        "cd ~/dfr-setup && ./dfr-run clone-rehearsal --yes --local"
    assert problems([runnable.run_command("clone", yes=True), runnable.run_command("prepare", local=True)],
                    tolerate=()) == []
    assert problems([replace(runnable.run_command("clone", yes=True), confirmed=False)], tolerate=()) != []


def test_install_config_and_joined() -> None:
    assert runnable.install_config_command("config.yaml") == Command(
        "sudo install -b -m 0640 -o root -g dfr config.yaml /etc/dsql-fallback-replicator/config.yaml")
    spaced = runnable.install_config_command("my config.yaml", "/etc/x.yaml")
    assert spaced.text.endswith('"my config.yaml" /etc/x.yaml')
    assert runnable.joined([dfr("init"), dfr("start")]) == "dfr init, then dfr start"
    assert runnable.joined([]) == ""


def test_wrap_command() -> None:
    wrap = runnable.wrap_command
    assert wrap("dfr status") == ["    dfr status"]
    text = "dfr admin checkpoint reset --all --to oldest --accept-stream-replaced --yes --verbose --json"
    assert wrap(text) == ["    dfr admin checkpoint reset --all --to oldest --accept-stream-replaced \\",
                          "      --yes --verbose --json"]
    # Exactly 76 columns fits on one line; on a line that goes on, the backslash counts.
    fits = "dfr " + "x" * 68
    assert wrap(fits) == [f"    {fits}"] and len(wrap(fits)[0]) == 76
    assert wrap("dfr " + "y" * 66 + " z") == ["    dfr " + "y" * 66 + " z"]            # the last line needs none
    assert wrap("dfr " + "y" * 67 + " z") == ["    dfr \\", "      " + "y" * 67 + " z"]
    # Spaces inside quotes are not break points; a word longer than the line stays whole.
    quoted = 'dfr shell target --write -c "SELECT pg_drop_replication_slot(\'dms_slot\') FROM somewhere long"'
    assert wrap(quoted) == ["    dfr shell target --write -c \\",
                            "      \"SELECT pg_drop_replication_slot('dms_slot') FROM somewhere long\""]
    word = "arn:" + "a" * 90
    assert wrap(f"echo {word} done") == ["    echo \\", f"      {word} \\", "      done"]
    assert wrap("a b", indent=0, more=2, width=2) == ["a \\", "  b"]
    assert wrap("grep -q 'dfr-end$' x.sh && (set -o pipefail; bash x.sh 2>&1 | tee x.log)", indent=0, width=40) == [
        "grep -q 'dfr-end$' x.sh && (set -o \\", "  pipefail; bash x.sh 2>&1 | tee x.log)"]
    # H15: an operator or a redirection stays on the line of the word before it, so no line starts
    # with one (read alone, it would change what runs). The bootstrap block's 72 columns since the
    # 2026-12-07 rename put "&& ./dfr-run" first on a line for a long rehearsal name.
    assert wrap("bash a-long-script-name.sh && ./dfr-run prepare --local", indent=0, width=30) == [
        "bash \\", "  a-long-script-name.sh && \\", "  ./dfr-run prepare --local"]
    assert wrap("bash x.sh 2>&1 | tee x.log", indent=0, width=16) == ["bash \\", "  x.sh 2>&1 | \\", "  tee x.log"]
    assert wrap("aws x --output text > dfr-prepare.sh", indent=0, width=22) == [
        "aws x --output \\", "  text > \\", "  dfr-prepare.sh"]
    # G06: an option that takes a value keeps it on its line, the break before the option, never
    # the option at a line's end and its value below; what runs is the same words.
    start = "dfr start --yes --confirm-migration-complete --confirm-target reporting-db"
    assert wrap(start) == ["    dfr start --yes --confirm-migration-complete \\", "      --confirm-target reporting-db"]
    assert " ".join(line.removesuffix(" \\").strip() for line in wrap(start)) == start
    for option in ("--tables", "--reason", "--since"):
        assert wrap(f"dfr x {'y' * 56} {option} value")[-1] == f"      {option} value", option
    # A value too long for a continuation line with its option stays a word of its own (exempt,
    # alone on its line), as before; an option's next word that is an option is no value.
    long = "dfr start --confirm-target " + "z" * 70
    assert wrap(long) == ["    dfr start --confirm-target \\", "      " + "z" * 70]
    assert wrap(f"dfr verify {'w' * 50} --tables --pk 1") == [f"    dfr verify {'w' * 50} --tables \\",
                                                               "      --pk 1"]


def test_the_run_line_is_wrapped_into_76_columns() -> None:
    # D25, H15: the 117-column clone line a terminal wrapped, and zsh ran as two.
    assert runnable.admin_shell_run_lines() == [
        "grep -q 'dfr-end$' dfr-prepare.sh && (set -o pipefail; \\",
        "  AWS_DEFAULT_OUTPUT=json bash dfr-prepare.sh 2>&1 | tee prepare.log)"]
    lines = runnable.admin_shell_run_lines("clone", "/etc/dsql-fallback-replicator/rehearsal.yaml",
                                           "CUTOVER_AT=2026-12-01T04:59:00Z")
    assert max(len(line) for line in lines) <= 76
    assert " ".join(line.removesuffix(" \\").strip() for line in lines) == runnable.admin_shell_run(
        "clone", "/etc/dsql-fallback-replicator/rehearsal.yaml", "CUTOVER_AT=2026-12-01T04:59:00Z")
    # Today's forms stay as they were (their callers move in their own wave).
    assert runnable.ADMIN_SHELL_RUN == runnable.admin_shell_run()


def test_the_operator_placeholders() -> None:
    assert "<security-group-id>" in runnable.OPERATOR_PLACEHOLDERS
    assert problems([replace(dfr("rollback", "--apply", "--reason", "<why you roll back>"), confirmed=True)],
                    tolerate=()) == []
    assert problems([replace(dfr("rollback", "--apply", "--reason", "<reason>"), confirmed=True)], tolerate=()) == [
        "'dfr rollback --apply --reason \"<reason>\"' leaves <reason> to fill in"]


# ----------------------------------------------------------------------------- the builders in the new names (step 1c)

def _every_builder() -> list[Command]:
    """One call of each builder, every form: what §8.8 checks after step 1c."""
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    built = [*runnable.start_commands(),
             runnable.init_command(), runnable.check_command(), runnable.logs_command(errors=True),
             runnable.tables_command(), runnable.tables_command(["app.a", "app.b"]),
             runnable.tables_command(every=True),
             runnable.config_show(), runnable.config_show("target.host", "baseline.mode"),
             runnable.config_set("baseline.mode=snapshot", "mapping.exclude_tables+=app.audit"),
             runnable.config_add("mapping.exclude_tables", "app.x"), runnable.config_unset("observability.log_level"),
             runnable.set_password_command("DFR_TARGET_PASSWORD"), runnable.stop_command(),
             runnable.stop_command(disable=True), runnable.activity_command(), runnable.dlq_list_command(),
             runnable.dlq_list_command(status="all", table="app.t", limit=10, verbose=True),
             runnable.checkpoint_show_command(), runnable.transactions_show_command(),
             runnable.transactions_show_command("open", "incomplete"),
             runnable.program_command(rehearsal, "run"), runnable.program_command(rehearsal, "init"),
             *runnable.return_to_dsql_steps(unfrozen_at=None),
             *runnable.return_to_dsql_steps(unfrozen_at="2026-12-05T08:00:00Z"),
             *runnable.rebuild_after_stream_replaced_commands(),
             runnable.shell_sql("SELECT 1", on="dsql"),
             runnable.shell_sql("CREATE INDEX ASYNC i ON a.t (c)", on="dsql", write=True),
             *(runnable.run_command(form, config, yes=yes, local=local) for form in runnable.FETCH_FORMS
               for config in (None, rehearsal) for yes in (False, True) for local in (False, True)),
             *(runnable.fetch_command(form) for form in runnable.FETCH_FORMS)]
    for init_section in (True, False):
        for phase in ("active", "stopped", "never"):
            for started in (True, False):
                built += after_config_change(init_section=init_section, phase=phase,  # type: ignore[arg-type]
                                             started=started)[1]
    return built


def test_the_new_builders() -> None:
    rehearsal = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    texts = {
        runnable.check_command(): "dfr check",
        runnable.tables_command(): "dfr status --tables",
        runnable.tables_command(["app.a", "app.b"]): "dfr status --tables app.a,app.b",
        runnable.tables_command(every=True): "dfr status --tables --verbose",
        runnable.config_show(): "dfr config",
        runnable.config_show("target.host"): "dfr config target.host",
        runnable.config_set("baseline.mode=snapshot", "a.b="): "dfr config set baseline.mode=snapshot a.b=",
        runnable.config_add("mapping.exclude_tables", "app.audit"): "dfr config set mapping.exclude_tables+=app.audit",
        runnable.config_unset("mapping.exclude_tables"): "dfr config set mapping.exclude_tables=",
        runnable.set_password_command("DFR_TARGET_PASSWORD"): "dfr config set-password DFR_TARGET_PASSWORD",
        runnable.stop_command(): "dfr stop",
        runnable.stop_command(disable=True): "dfr stop --disable",
        runnable.activity_command(): "dfr logs --activity",
        runnable.dlq_list_command(): "dfr admin dlq",
        runnable.dlq_list_command(status="all", table="app.t", limit=5, verbose=True):
            "dfr admin dlq --status all --table app.t --limit 5 --verbose",
        runnable.checkpoint_show_command(): "dfr admin checkpoint",
        runnable.transactions_show_command(): "dfr admin transactions",
        runnable.transactions_show_command("open", "acked"): "dfr admin transactions --status open --status acked",
        runnable.program_command(rehearsal, "run"):
            "sudo -u dfr DFR_STATE_DIR=/var/lib/dsql-fallback-replicator "
            "DFR_ENV_FILE=/etc/dsql-fallback-replicator/env "
            f"/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator {rehearsal} run",
    }
    assert {command: command.text for command in texts} == texts
    assert all(command.where == "host" and not command.confirmed for command in texts)
    for bad in ((), ("baseline.mode",)):
        with pytest.raises(ValueError):
            runnable.config_set(*bad)
    with pytest.raises(ValueError):
        runnable.program_command(rehearsal)
    # The rehearsal's run, as §4.3 prints it: wrapped by the renderer within 76 columns.
    assert runnable.wrap_command(runnable.program_command(rehearsal, "run").text) == [
        "    sudo -u dfr DFR_STATE_DIR=/var/lib/dsql-fallback-replicator \\",
        "      DFR_ENV_FILE=/etc/dsql-fallback-replicator/env \\",
        "      /opt/dsql-fallback-replicator/bin/dsql-fallback-replicator \\",
        "      /etc/dsql-fallback-replicator/rehearsal.yaml run"]


def test_every_builder_prints_a_command_that_runs_as_printed() -> None:
    """§8.8 after step 1c: every builder's command passes the checks with no tolerance, and none
    carries --yes unless it is a script's line (confirmed); none names dfr restart or the flags the
    start and init now ask for themselves."""
    built = _every_builder()
    assert problems(built, tolerate=()) == []
    assert [command for command in built if "--yes" in command.text.split() and not command.confirmed] == []
    assert [command for command in built if command.text.split()[:2] == ["dfr", "restart"]
            or "--reset-crash-limit" in command.text or "--confirm-migration-complete" in command.text] == []
    assert problems_in(rebuild_after_stream_replaced(), tolerate=()) == []
