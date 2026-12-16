# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A remedy note is a lowercase fragment with no final period (the 2026-12-07 output review,
STYLE rule 2, finding X4): the ``→`` notes of the items, the ``next:`` and ``then:`` notes, and
``ReplicatorError.action`` and ``why``. The screens join them with ``:`` to their commands and with
``; `` to each other (``errors.with_restarts``), so a capital or a period in the middle of a line
reads as two sentences glued together ("Retried automatically.: dfr status").

A literal scan of ``src``, as ``test_user_text.py`` does for the spec's references: every string
that is passed as one of these notes (a keyword argument, the note of ``Check``, ``add`` and
``command_lines``, and the module constants named ``*_ACTION`` and ``*_NOTE``). A text that starts
with a name the reader knows as written (``AWS``, ``Kinesis``, an environment variable) is not a
sentence; one that starts with a value (an f-string's ``{…}``) is judged by what follows. A
two-sentence note is reworded, not lowercased: a period inside a note fails as well."""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src" / "dsql_fallback_replicator"

# The keyword arguments that carry a remedy note or a why.
NOTE_KEYWORDS = frozenset({"action", "note", "next_note", "then_note", "why"})
# Calls whose positional argument at the index is the note: Check(state, label, detail, action),
# Checklist.add(state, label, detail, action), command_lines(note, commands).
POSITIONAL = {"Check": 3, "add": 3, "command_lines": 0}
# Module constants that are notes.
CONSTANT = re.compile(r"(?:^|_)(?:ACTION|NOTE)$")
# A note may start with a name that is written with a capital: an acronym or an environment
# variable (all capitals), or one of these.
NAMES = ("Aurora", "CloudShell", "Ctrl-C", "Enter", "Kinesis", "MySQL", "PostgreSQL", "Secrets Manager",
         "Session Manager")
# A period that ends a sentence inside a note: after a word, before a capital or the end.
SENTENCE_INSIDE = re.compile(r"[a-z0-9)}\]`'\"]\. +[A-Z]")


def text_of(node: ast.AST) -> Optional[list[str]]:
    """The texts a node can be, ``{}`` for a value; None when it is no literal."""
    if isinstance(node, ast.Constant):
        return [node.value] if isinstance(node.value, str) else None
    if isinstance(node, ast.JoinedStr):
        return ["".join(part.value if isinstance(part, ast.Constant) else "{}" for part in node.values)]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = text_of(node.left), text_of(node.right)
        if left is None and right is None:
            return None
        return [a + b for a in (left or ["{}"]) for b in (right or ["{}"])]
    if isinstance(node, ast.IfExp):
        texts = [*(text_of(node.body) or []), *(text_of(node.orelse) or [])]
        return texts or None
    return None


def _callee(node: ast.Call) -> str:
    func = node.func
    return func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""


def notes(tree: ast.AST) -> Iterator[tuple[int, str, str]]:
    """``(line, what, text)`` for every note literal in ``tree``."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for keyword in node.keywords:
                if keyword.arg in NOTE_KEYWORDS:
                    for text in text_of(keyword.value) or ():
                        yield keyword.value.lineno, f"{keyword.arg}=", text
            index = POSITIONAL.get(_callee(node))
            if index is not None and len(node.args) > index:
                for text in text_of(node.args[index]) or ():
                    yield node.args[index].lineno, f"{_callee(node)}()", text
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) \
                and (CONSTANT.search(node.targets[0].id) or node.targets[0].id in NOTE_KEYWORDS):
            # A module constant, or a local ``action = ...`` / ``note = ...`` passed on below.
            for text in text_of(node.value) or ():
                yield node.lineno, node.targets[0].id, text


def problems(text: str) -> list[str]:
    """What breaks STYLE rule 2 in one note."""
    found = []
    words = text.lstrip()
    while words.startswith("{}"):                       # a value first: judge what follows it
        words = words[2:].lstrip(" :;,")
    first = re.match(r"[^\s:;,(]+", words)
    if first and first[0][:1].isupper() and not words.startswith(NAMES):
        head = first[0].rstrip(".")
        if not re.fullmatch(r"[A-Z0-9_]+(?:[-/][A-Z0-9_]+)*[s=]?", head):     # AWS, DFR__X, ARNs, KEY=
            found.append("starts with a capital")
    if text.rstrip().endswith(".") and not text.rstrip().endswith(("...", "e.g.", "i.e.")):
        found.append("ends with a period")
    if SENTENCE_INSIDE.search(text):
        found.append("holds two sentences")
    return found


def test_the_scan_finds_what_it_is_for() -> None:
    assert problems("Retried automatically.") == ["starts with a capital", "ends with a period"]
    assert problems("check the network. Then run it again") == ["holds two sentences"]
    assert problems("{}. Run it again") == ["holds two sentences"]
    plain = ["check the TLS settings: which file sets them", "AWS refused this host's credentials",
             "Kinesis is out of reach", "DFR__TARGET__HOST sets it", "KEY= takes a key out of {}", "{} lacks kinesis:ListShards",
             "Secrets Manager is limiting the calls", "set it in /etc/dsql-fallback-replicator/config.yaml",
             "run it again (runbook, Returning to DSQL after a rollback)", "SNS topic dfr-alerts"]
    assert {text: problems(text) for text in plain} == {text: [] for text in plain}
    source = ('raise E("x", action="Check it.")\nSERVER_ACTION = "Try again."\n'
              'Check("fail", "x", "y", f"Fix {a}.")\ncommand_lines("Next.", ())\n')
    tree = ast.parse(source + 'note = "Look at it."\n')
    assert sorted((line, what) for line, what, _ in notes(tree)) == [
        (1, "action="), (2, "SERVER_ACTION"), (3, "Check()"), (4, "command_lines()"), (5, "note")]


def test_remedy_notes_are_lowercase_fragments_without_a_final_period() -> None:
    found = []
    paths = sorted(SOURCE.rglob("*.py"))
    assert len(paths) > 50                      # the scan really reads the package
    for path in paths:
        tree = ast.parse(path.read_text(), filename=str(path))
        for line, what, text in notes(tree):
            for problem in problems(text):
                found.append(f"{path.relative_to(ROOT)}:{line}: {what} {problem}: {text[:80]!r}")
    assert found == []
