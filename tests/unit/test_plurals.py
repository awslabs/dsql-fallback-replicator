# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""No ``1 rows`` (left-2 of the 2026-12-09 CLI benchmark): a count goes through ``output.count``,
which says ``1 row`` and ``2 rows``. The cited ``1 rows`` was fixed (V6d, C3); these scans keep a
new one from coming back. The first reads the source: an f-string that puts a value straight
before a plural noun is refused unless the allowlist says why that value is never 1 (or is a
word, not a number). The second reads the admin shell's typical clone and teardown scripts: bash
that prints ``$N items`` does so only in the branch where ``$N`` is not 1."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import dsql_fallback_replicator
from dsql_fallback_replicator.cli import setup_cmd, setup_forms

from .setup_harness import INSTANCE, SERVICE_CONFIG, clone_config
from .test_setup_forms import record

SOURCE = Path(dsql_fallback_replicator.__file__).parent
NOUNS = ("rows", "tables", "items", "records", "shards", "files", "statements", "streams")
_NOUN = re.compile(rf"^ ({'|'.join(NOUNS)})\b")

# (file under the package, the value's source, the noun): why it never reads "1 <noun>s".
ALLOWED = {
    ("apply/applier.py", "received_last_hour", "records"):
        "said only from int(1 / ratio_1h) records up (100 at the default): never 1",
    ("cli/status_cmd.py", "t['total']", "records"):
        "{received}/{total} records of an incomplete transaction: a fraction, read as the total",
    ("cli/admin_tables.py", "len(work)", "tables"):
        "the len(work) == 1 branch names the table instead",
    ("cli/cutback_cmd.py", "len(tables)", "tables"):
        "_named names one to three tables; the count is from 4 up",
    ("cli/admin_tables.py", "'has' if len(missing) == 1 else 'have'", "rows"): "a verb, not a count",
    ("cli/init_checks.py", "'holds' if len(holding) == 1 else 'hold'", "rows"):
        "a verb, not a count (existing_rows, batch F's review F-UX-19)",
    ("cli/admin_mapping.py", "'their' if many else 'its'", "rows"): "a possessive, not a count",
    ("cli/init_cmd.py", "'their' if many else 'its'", "rows"): "a possessive, not a count",
    ("cli/cutback_cmd.py", "_their(n)", "statements"): "a possessive, not a count",
    ("cli/init_cmd.py", "META_SCHEMA", "statements"): "the state store's name (_dfr_meta statements)",
}


def _bare_plurals() -> dict[tuple[str, str, str], list[int]]:
    """Each f-string value followed at once by `` <noun>``, by (file, value, noun): its lines."""
    found: dict[tuple[str, str, str], list[int]] = {}
    for path in sorted(SOURCE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.JoinedStr):
                continue
            for value, after in zip(node.values, node.values[1:]):
                if not (isinstance(value, ast.FormattedValue) and isinstance(after, ast.Constant)
                        and isinstance(after.value, str)):
                    continue
                noun = _NOUN.match(after.value)
                if noun:
                    key = (path.relative_to(SOURCE).as_posix(), ast.unparse(value.value), noun.group(1))
                    found.setdefault(key, []).append(node.lineno)
    return found


def test_no_count_goes_straight_before_a_plural_noun() -> None:
    found = _bare_plurals()
    new = {f"{file}:{lines[0]}: {{{value}}} {noun}" for (file, value, noun), lines in found.items()
           if (file, value, noun) not in ALLOWED}
    assert not new, ("a count before a plural reads '1 rows' when it is 1: use output.count(n, 'row'), or "
                     f"add it to ALLOWED with why it is never 1: {sorted(new)}")


def test_every_allowed_plural_is_still_there() -> None:
    """An entry whose f-string went away goes too: the allowlist names only what is there."""
    assert set(ALLOWED) - set(_bare_plurals()) == set()


# The scripts count the nouns above, and once the teardown its AWS calls (``($DELETED calls)``,
# its log's count, which the 2026-12-19 retest (problem 73) took away: the log counts rows now).
SCRIPT_NOUNS = (*NOUNS, "calls")
_SCRIPT_PLURAL = re.compile(rf"\$\{{?(?P<name>\w+)\}}? (?:{'|'.join(SCRIPT_NOUNS)})\b")


def _unguarded(script: str) -> list[str]:
    """The lines that print ``$N <noun>s`` with no ``$N == 1`` (or ``!= 1``) test on that line or
    the one before, as ``[[ $N == 1 ]]`` or ``((N == 1))``: the branch that says ``1 item`` is
    missing."""
    lines = script.splitlines()
    bare = []
    for index, line in enumerate(lines):
        for found in _SCRIPT_PLURAL.finditer(line):
            name = found.group("name")
            guard = re.compile(rf"\$\{{?{name}\}}? [!=]= 1 \]\]|\(\( ?\$?{name} [!=]= 1 ?\)\)")
            if not (guard.search(line) or index and guard.search(lines[index - 1])):
                bare.append(line.strip())
    return bare


def test_the_typical_clone_and_teardown_scripts_count_in_the_singular_too() -> None:
    cfg = clone_config()
    clone = setup_cmd.render_clone(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                   host_groups=["sg-0aaa1111bbbb2222c"])
    teardown = setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record())
    assert _SCRIPT_PLURAL.search(clone)                   # the scan sees the guarded count there today
    for script in (clone, teardown):
        assert _unguarded(script) == []


def test_the_script_scan_finds_an_unguarded_count() -> None:
    assert _unguarded('echo "$LEFT items need you"') == ['echo "$LEFT items need you"']
    assert _unguarded('if [[ $LEFT == 1 ]]; then echo "1 item"\nelse echo "$LEFT items"; fi') == []
    assert _unguarded('N="${LEFT} tables"; [[ $LEFT != 1 ]] || N="1 table"') == []
    assert _unguarded('T="($DELETED calls)"; ((DELETED != 1)) || T=${T/calls/call}') == []
    other = 'T="($DELETED calls)"; ((LEFT != 1)) || T=${T/calls/call}'       # a test of another count
    assert _unguarded(other) == [other]
