# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Operators read the output, not the Korean spec: no text they see cites a requirement, a design
section or a decision ("requirement 8-12", "(20-19)", "design §18.1", "(D17)").

The rendered checks cover what can be produced without a database: ``setup`` in
every form, the status actions, the pure ``init`` checks, every ``rollback`` scenario of
``test_cutback_output`` (text and JSON) and the shipped operator files. The first four are in
``test_user_text_setup.py``, ``test_user_text_status.py``, ``test_user_text_init.py`` and
``test_user_text_rollback.py``; the pattern is in ``user_text.py``. The source scan covers
the rest (log messages, notifications, errors raised deep in ``run``): every string literal
under ``src`` except docstrings, which only developers read.
"""

from __future__ import annotations

import ast
import io
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError, NoCredentialsError

from dsql_fallback_replicator.cli.admin_dlq import run_purge
from dsql_fallback_replicator.config import render_example_config
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.source.aws import aws_error

from .user_text import SPEC_REFERENCE, _config, references

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src" / "dsql_fallback_replicator"


def test_the_pattern_finds_what_it_is_for() -> None:
    cited = ["(requirement 8-12)", "requirements 1-9, 20-3", "Requirement 19-9: lag", "(20-19)", "(8-6)",
             "(17-11-3)", "(20-6a)", "(20-13~15, D17)", "(D17)", "(see D17)", "per D17.", "(D17 and D22)",
             "(20-19; D17)", "(D17; 20-19)", "x; D44)", "(design D21)", "decision D21", "(design §18.1, §18.2)",
             "(1-9, 20-3)", "(see 20-19)", "see 20-19.", "(20-19 and 20-17)", "(cf. 20-19)", "[20-19]",
             "(task 15.2)", "task 12"]
    assert [c for c in cited if not SPEC_REFERENCE.search(c)] == []
    plain = ["2012-10-17", "(2026-11-01)", "retention 168 h", "is not in 8-4-4-4-12 form", "(8-4-4-4-12)",
             "2026-11-01 14:32:07 UTC (4m 12s ago)", "<DbClusterResourceId>", "MySQL 8.0.23 or later",
             "Aurora MySQL 3.x", "(runbook b)", "pk IN (1, 2)", "[0-9a-f]", "(1-1000 rows)", "MD5", "AWS::KMS::Key"]
    assert [p for p in plain if SPEC_REFERENCE.search(p)] == []


# --------------------------------------------------------------------------- errors, files, source


def test_errors_raised_before_any_database() -> None:
    no_services: Any = None             # refused before it opens anything
    with pytest.raises(ReplicatorError) as purge:
        # The --yes refusal now counts what it would delete first (a database); the choice is
        # still checked before: the literal scan below covers the refusal's text.
        run_purge(_config("aurora-mysql"), no_services, ids=[], purge_all=False, replayed=False, yes=False,
                  out=io.StringIO())
    denied = ClientError({"Error": {"Code": "AccessDenied", "Message": "no"}}, "GetRecords")
    errors = [purge.value, aws_error(NoCredentialsError(), "Kinesis"), aws_error(denied, "Kinesis")]
    assert references("\n".join(f"{e.what}\n{e.why or ''}\n{e.action or ''}" for e in errors)) == []


def test_operator_files() -> None:
    """The example configuration (generated from the field descriptions) and the deploy files,
    comments included: operators read them as they install the unit."""
    assert references(render_example_config()) == []
    deploy = sorted((ROOT / "deploy").iterdir())
    assert {p.name for p in deploy} >= {"dsql-fallback-replicator.service"}
    assert {p.name: references(p.read_text()) for p in deploy} == {p.name: [] for p in deploy}


def _docstrings(tree: ast.AST) -> set[int]:
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) \
                    and isinstance(first.value.value, str):
                found.add(id(first.value))
    return found


def test_string_literals_in_the_source() -> None:
    """Messages, actions, log text and notifications are string literals; docstrings are not output."""
    found = []
    paths = sorted(SOURCE.rglob("*.py"))
    assert len(paths) > 50                      # the scan really reads the package
    for path in paths:
        tree = ast.parse(path.read_text(), filename=str(path))
        skip = _docstrings(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip \
                    and SPEC_REFERENCE.search(node.value):
                found.append(f"{path.relative_to(ROOT)}:{node.lineno}: {node.value!r}")
    assert found == []
