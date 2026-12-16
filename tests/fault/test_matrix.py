# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The fault matrix is complete (task 15.1): every row of ``fault_matrix.md`` (next to this file)
has exactly one test under tests/fault, and that test lists the row's requirement numbers.

``fault_matrix.md`` is a copy of Appendix A of the requirements, so the check also runs in the
public release, which leaves the design notes out. Where the notes are present, the copy is
checked against them.

Needs no database: the tests are read with ``ast``, not imported.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
FAULT_TESTS = Path(__file__).parent
MATRIX = FAULT_TESTS / "fault_matrix.md"
# The design notes: in the repository, not in the public release (.gitattributes export-ignore).
REQUIREMENTS = ROOT / ".kiro" / "specs" / "dsql-fallback-replicator" / "requirements.md"
ROW_LINE = re.compile(r"^\| A\d+ \|")
ID_LINE = re.compile(r"^(A\d+): \S")
REQUIREMENTS_LINE = re.compile(r"^Requirements: (.+)$")
# D48 (design section 3.20): the CloudWatch feature these rows' expected behaviour named was removed.
# The copy here says status's verdict and run's SNS notice instead; Appendix A of the requirements
# keeps the old word until its owner updates it. The word is escaped so that a search of the tree for
# it finds only the documents that still use it.
REMOVED_FEATURE_ROWS = ("A4", "A32", "A33", "A34")
REMOVED_WORD = "\uc54c\ub78c"
BEHAVIOUR = 3                                   # the expected-behaviour cell


def table_rows(text: str) -> dict[str, list[str]]:
    """Row ID -> the row's cells, for every ``| A<n> | ...`` line of ``text``."""
    rows: dict[str, list[str]] = {}
    for line in text.splitlines():
        if not ROW_LINE.match(line):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        assert len(cells) == 6, f"fault matrix row with {len(cells)} cells: {line}"
        assert cells[0] not in rows, f"duplicate row ID {cells[0]}"
        rows[cells[0]] = cells
    return rows


def appendix_rows() -> dict[str, str]:
    """Row ID -> the requirement numbers cell."""
    return {row: cells[-1] for row, cells in table_rows(MATRIX.read_text(encoding="utf-8")).items()}


def fault_tests() -> dict[str, tuple[str, str]]:
    """Test name -> (row ID, requirements line) for every test function under tests/fault."""
    found: dict[str, tuple[str, str]] = {}
    for path in sorted(FAULT_TESTS.glob("test_*.py")):
        if path.name == Path(__file__).name:
            continue
        for node in ast.parse(path.read_text(encoding="utf-8")).body:
            if not isinstance(node, ast.FunctionDef) or not node.name.startswith("test_"):
                continue
            name = f"{path.name}::{node.name}"
            lines = (ast.get_docstring(node) or "").splitlines()
            first = ID_LINE.match(lines[0]) if lines else None
            assert first is not None, f"{name}: the docstring must start with 'A<n>: <scenario>'"
            requirements = [m.group(1) for m in map(REQUIREMENTS_LINE.match, lines) if m]
            assert len(requirements) == 1, f"{name}: needs exactly one 'Requirements: ...' line"
            found[name] = (first.group(1), requirements[0].strip())
    return found


def test_the_appendix_has_numbered_rows() -> None:
    rows = appendix_rows()
    assert list(rows) == [f"A{n}" for n in range(1, len(rows) + 1)]
    assert len(rows) >= 48


def test_every_row_has_exactly_one_fault_test_with_its_requirements() -> None:
    rows = appendix_rows()
    tests = fault_tests()
    by_row: dict[str, list[str]] = {}
    for name, (row, _) in tests.items():
        by_row.setdefault(row, []).append(name)
    assert not sorted(set(by_row) - set(rows)), "tests name rows that the fault matrix does not have"
    missing = [row for row in rows if row not in by_row]
    assert not missing, f"fault matrix rows without a fault test: {missing}"
    doubled = {row: names for row, names in by_row.items() if len(names) > 1}
    assert not doubled, f"rows with more than one fault test: {doubled}"
    wrong = {name: (listed, rows[row]) for name, (row, listed) in tests.items() if listed != rows[row]}
    assert not wrong, f"requirement numbers differ from the fault matrix (test, matrix): {wrong}"


@pytest.mark.skipif(not REQUIREMENTS.exists(), reason="the design notes are not part of the public release")
def test_the_matrix_is_appendix_a_of_the_requirements() -> None:
    text = REQUIREMENTS.read_text(encoding="utf-8")
    appendix = text[text.index("## 부록 A."):text.index("## 부록 B.")]
    ours, theirs = table_rows(MATRIX.read_text(encoding="utf-8")), table_rows(appendix)
    for row in REMOVED_FEATURE_ROWS:
        assert REMOVED_WORD not in ours[row][BEHAVIOUR], f"{row} still names the removed feature (D48)"
        if row in theirs and REMOVED_WORD in theirs[row][BEHAVIOUR]:      # the requirements not updated yet
            theirs[row] = [*theirs[row][:BEHAVIOUR], ours[row][BEHAVIOUR], *theirs[row][BEHAVIOUR + 1:]]
    assert ours == theirs, \
        "tests/fault/fault_matrix.md differs from Appendix A of the requirements: copy the table again"


def test_no_row_names_the_removed_feature() -> None:
    """D48: status's verdict and run's SNS notice say what the removed CloudWatch feature said."""
    rows = table_rows(MATRIX.read_text(encoding="utf-8"))
    assert [row for row, cells in rows.items() if any(REMOVED_WORD in cell for cell in cells)] == []
