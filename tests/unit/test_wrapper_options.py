# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Every option a command's help lists goes through deploy/dfr (the benchmark review of
2026-12-09, item 11): the wrapper routes on the command's words with --debug, --no-color and
--set passed over before and between them, hands the program the words as typed, and dfr logs
takes each option its help lists. Under sh, dash and bash, as test_deploy.py runs the wrapper."""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import pytest

from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.cli.main import build_parser, parse_args

from .test_deploy import _CONFIG, _PROGRAM, AS_DFR, AS_ROOT, RENDER, _shells, _wrapper

# A value for an option that takes one, by its metavar (the routing never reads it).
_VALUES = {"N": "5", "FMT": "cat", "TIME": "today", "RE": "deadlock", "PRIO": "err", "KEY=VALUE": "a.b=1",
           "SECONDS": "5", "T1,T2": "app.t", "TEXT": "why", "DIGEST": "x", "PATH": "/tmp/x"}
COMMON = (["--debug"], ["--no-color"], ["--set", "a.b=1"], ["--set=a.b=1"])


def _parser(path: tuple[str, ...]) -> argparse.ArgumentParser:
    parser: argparse.ArgumentParser = build_parser()
    for word in path:
        sub = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
        parser = sub.choices[word]
    return parser


def _listed(path: tuple[str, ...]) -> list[list[str]]:
    """The options the help of ``path`` lists, each with a value when it takes one; a noun that
    lists alone lists its listing's options too (``_Parser.format_help``)."""
    parsers = [_parser(path)]
    hidden = surface.BARE_NOUNS.get(path) or ("view" if path == ("config",) else None)
    if hidden:
        parsers.append(_parser((*path, hidden)))
    found: dict[str, list[str]] = {}
    for parser in parsers:
        for action in parser._actions:
            if action.help is argparse.SUPPRESS or not action.option_strings:
                continue
            for option in action.option_strings:
                if action.nargs == 0:
                    found[option] = [option]
                else:
                    metavar = action.metavar or (action.choices and next(iter(action.choices))) or "1"
                    found[option] = [option, _VALUES.get(str(metavar), str(metavar))]
    return list(found.values())


_LEAVES = [leaf.path for leaf in surface.LEAVES if leaf.path]


def _user(stdout: str) -> str:
    """Who the wrapper ran the program as: dfr or root; the journal (dfr logs's view or
    journalctl's own lines) as journal; the person, without sudo (help, batch D's D27), as
    caller."""
    first = stdout.splitlines()[0] if stdout else ""
    if first.startswith("env -i "):
        return "caller"
    words = re.findall(r"\[([^]]*)\]", first)
    if "journalctl" in words or first.startswith(" ".join(["sudo", *(f"[{w}]" for w in RENDER[1:])])):
        return "journal" if "--activity" not in words else "dfr"
    if words[:2] == ["-u", "dfr"]:
        return "dfr"
    return "root" if words[:1] == ["DFR_WRAPPER=1"] else "?"


def _program_words(stdout: str) -> list[str]:
    words = re.findall(r"\[([^]]*)\]", stdout.splitlines()[0])
    return words[words.index(_PROGRAM) + 1:]


@pytest.mark.parametrize("path", _LEAVES, ids=lambda path: " ".join(path))
def test_every_option_a_help_lists_goes_through_the_wrapper(path: tuple[str, ...], tmp_path: Path) -> None:
    """Each listed option after the command's words: the wrapper runs it as the command's user
    (its help as the person) and hands the program the words as typed; dfr logs runs the journal or the
    activity log, never refusing an option its help lists."""
    shell = _shells()[0]
    alone = _user(_wrapper(list(path), tmp_path, shell).stdout)
    candidate = tmp_path / "candidate.yaml"
    candidate.write_text("source: {}\n")
    for option in _listed(path):
        if option[0] == "--file":
            option = [option[0], str(candidate)]
        typed = [*path, *option]
        done = _wrapper(typed, tmp_path, shell)
        assert done.returncode == 0 and done.stderr == "", (typed, done.stderr)
        if option[0] in ("-h", "--help"):
            assert _user(done.stdout) == "caller", typed         # help needs neither root nor dfr
            continue
        if option == ["--example"]:
            assert _user(done.stdout) == "dfr", typed            # configure --example only prints
            continue
        if path == ("logs",):
            assert _user(done.stdout) in ("journal", "dfr"), (typed, done.stdout)
            continue
        assert _user(done.stdout) == alone, (typed, done.stdout)
        if option[0] == "--file":                                # the file on standard input (D33)
            assert _program_words(done.stdout) == [_CONFIG, *path, "--file", "-", "--label",
                                                   str(candidate.resolve())], typed
            continue
        assert _program_words(done.stdout) == [_CONFIG, *typed], typed


def _common_forms(path: tuple[str, ...], tmp_path: Path, shell: str,
                  options: tuple[list[str], ...] = COMMON) -> None:
    """Each common option before the words, after them and between them: the user is the one of
    the words alone."""
    alone = _user(_wrapper(list(path), tmp_path, shell).stdout)
    for option in options:
        forms = [[*option, *path], [*path, *option]]
        if len(path) > 1:
            forms.append([path[0], *option, *path[1:]])
        for typed in forms:
            done = _wrapper(typed, tmp_path, shell)
            assert done.returncode == 0, (shell, typed, done.stderr)
            if path == ("logs",) and option[0].startswith("--set"):
                # Its help lists no --set: the program refuses it, as dfr.
                assert _user(done.stdout) == "dfr", (shell, typed)
                continue
            assert _user(done.stdout) == alone, (shell, typed, done.stdout)


@pytest.mark.parametrize("path", _LEAVES, ids=lambda path: " ".join(path))
def test_the_common_options_may_come_before_and_between_the_words(path: tuple[str, ...], tmp_path: Path) -> None:
    _common_forms(path, tmp_path, _shells()[0], (["--no-color"], ["--set", "a.b=1"]))


@pytest.mark.parametrize("path", [("start",), ("config", "set"), ("admin", "resync"), ("admin", "state", "reset"),
                                  ("logs",), ("status",)], ids=lambda path: " ".join(path))
def test_the_common_options_route_so_in_every_shell(path: tuple[str, ...], tmp_path: Path) -> None:
    for shell in _shells():
        _common_forms(path, tmp_path, shell)


@pytest.mark.parametrize("typed", [["--set", "start"], ["--set", "stop", "status"], ["--set", "teardown"],
                                   ["--set", "config", "set", "a=1"], ["--set=start"],
                                   ["--debug", "--set", "admin", "resync"]])
def test_the_value_of_a_set_is_never_a_command(typed: list[str], tmp_path: Path) -> None:
    for shell in _shells():
        done = _wrapper(typed, tmp_path, shell)
        assert done.returncode == 0, (shell, done.stderr)
        assert done.stdout.strip().startswith(" ".join(["sudo", *(f"[{w}]" for w in AS_DFR[1:])])), (shell, typed)
    assert parse_args([_CONFIG, "--set", "start"]).command is None
    assert parse_args([_CONFIG, "--set", "stop", "status"]).command == "status"


def test_root_options_route_by_the_command(tmp_path: Path) -> None:
    for shell in _shells():
        for typed, runs in ((["--debug", "--no-color", "start"], AS_ROOT), (["--set", "a=1", "stop"], AS_ROOT),
                            (["--debug", "status"], AS_DFR), (["--json", "start"], AS_DFR)):
            done = _wrapper(typed, tmp_path, shell)
            assert done.stdout.strip() == " ".join(["sudo", *(f"[{w}]" for w in runs[1:]), *(f"[{w}]" for w in typed)]), \
                (shell, typed)
