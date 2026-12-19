# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rollback sees reloads (§3.17, D44, A3, H28, H29).

- A resync that runs, or one an interruption left unfinished, holds tables half-reloaded: a
  rollback then would freeze them so. It is a failed check, which --force accepts.
- A table is verified only by a match after its last reload and after the last checkpoint reset:
  a match from before speaks for the rows the resync replaced, or for a gap.
- The trust report counts "changed since" from the match's as-of, only for a verified table: the
  rows a resync wrote are not changes since an older match (1.9 M of them were, H29).
- Tables left out on purpose are a note with --verbose, never a look, and a cut list ends with
  its count, the command beside it listing them all (H28).
"""

from __future__ import annotations

import dataclasses
import json
from datetime import timedelta

import pytest

from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.meta.resync_run import ResyncRun

from .test_cutback_output import NOW, Scenario, at, checks, cutback, flat, mapping, matched, reloaded

UNIT = "dsql-fallback-replicator-resync"


def running() -> Scenario:
    """A resync started 10 minutes ago: app.items done, app.orders in its upsert phase."""
    run = ResyncRun("r1", "ssm-user", NOW - timedelta(minutes=10), ("app.items", "app.orders"),
                    {"app.orders": 4_000_000, "app.items": 800}, UNIT, None, None)
    return Scenario(resync=run, resync_running=True,
                    progress=[reloaded("app.items", 0.15), reloaded("app.orders", 0.1, done=False)])


def interrupted() -> Scenario:
    """A resync that stopped with app.orders half-reloaded; nothing runs now."""
    run = ResyncRun("r1", "ssm-user", NOW - timedelta(hours=2), ("app.orders",), {"app.orders": 4_000_000}, UNIT,
                    None, None)
    return Scenario(resync=run, progress=[reloaded("app.orders", 2, done=False)])


def test_a_running_resync_fails_and_force_accepts_it(monkeypatch: pytest.MonkeyPatch) -> None:
    code, raw = cutback(monkeypatch, running(), as_json=True)
    document = json.loads(raw)
    assert code == 1
    [(state, detail)] = checks(document, "resync")
    assert state == "fail"
    assert detail == ("a resync is reloading app.orders (upsert phase, 1.2 M of about 4.0 M rows): a rollback now "
                      "freezes a half-reloaded table")
    [resync] = [c for c in document["checks"] if c["label"] == "resync"]
    assert resync["commands"] == ["dfr status --wait --timeout 24h"] and "--force" in resync["action"]
    assert document["resync"]["running"] and document["resync"]["current"]["table"] == "app.orders"
    # The table a resync holds is the resync check's; the one it reloaded is not verified since.
    assert checks(document, "verified") == [("fail", "1 table is not verified since its reload: app.items")]
    s = running()
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason="DSQL incident INC-1")
    assert code == 0 and s.freezes == 1 and json.loads(raw)["forced"]


def test_an_interrupted_resync_fails_with_the_resync_that_resumes_it(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = cutback(monkeypatch, interrupted())
    assert code == 1
    # The row and its step (G10): next: is the resync that resumes it.
    assert text == ("dry run: a rollback now would be refused (1 check fails)\n"
                    "  ✗ an interrupted resync left 1 table half-reloaded\n"
                    "\n"
                    "next: [host] run it again (it resumes):\n"
                    "    dfr admin resync --tables app.orders\n")
    started = NOW - timedelta(hours=2) + timedelta(seconds=30)
    _, verbose = cutback(monkeypatch, interrupted(), verbose=True)
    assert f"✗ resync an interrupted resync left 1 table half-reloaded: app.orders (upsert phase since " \
           f"{at(started)}, 1.2 M rows copied)" in flat(verbose)
    assert "not verified since its reload: app.orders" not in verbose     # the resync check names it
    _, raw = cutback(monkeypatch, interrupted(), as_json=True)
    [resync] = [c for c in json.loads(raw)["checks"] if c["label"] == "resync"]
    assert resync["action"] == ("run it again (it resumes when that is still correct), or accept it with --force")
    assert resync["commands"] == ["dfr admin resync --tables app.orders"]
    s = interrupted()
    assert cutback(monkeypatch, s, "apply", force=True, reason="DSQL incident INC-1")[0] == 0 and s.freezes == 1
    s = interrupted()
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, reason="DSQL incident INC-1")
    assert code == 1 and json.loads(raw)["refused"] and s.freezes == 0


def test_the_resync_check_counts_one_row_and_one_table_in_the_singular() -> None:
    """``1 rows copied`` and ``of 1 tables done`` (the review of 2026-12-08, R5-screens)."""
    from dsql_fallback_replicator.cli.cutback_cmd import _rows_copied
    from dsql_fallback_replicator.cli.output import count

    assert [_rows_copied(n) for n in (1, 2, 1_200_000, None)] == [
        "1 row copied", "2 rows copied", "1.2 M rows copied", "? rows copied"]
    assert f"0 of {count(1, 'table')} done" == "0 of 1 table done"


@pytest.mark.parametrize(("estimates", "rows", "said"), [
    ({}, 1, "(upsert phase, 1 row)"),                       # no estimate: "1 rows" before (V6d)
    ({}, 2, "(upsert phase, 2 rows)"),
    ({"app.orders": 1}, 0, "(upsert phase, 0 of about 1 row)"),
    ({"app.orders": 4_000_000}, 1_204_331, "(upsert phase, 1.2 M of about 4.0 M rows)"),
])
def test_a_running_resync_counts_its_rows_in_the_singular(monkeypatch: pytest.MonkeyPatch, estimates: dict[str, int],
                                                          rows: int, said: str) -> None:
    """The running resync's table reads "(upsert phase, 1 row)" (output.count), not "1 rows", with
    or without the row estimate (the review of 2026-12-08; V6d of the 2026-12-08 changes)."""
    run = ResyncRun("r1", "ssm-user", NOW - timedelta(minutes=10), ("app.orders",), estimates, UNIT, None, None)
    progress = dataclasses.replace(reloaded("app.orders", 0.1, done=False), rows_upserted=rows)
    _, raw = cutback(monkeypatch, Scenario(resync=run, resync_running=True, progress=[progress]), as_json=True)
    [(state, detail)] = checks(json.loads(raw), "resync")
    assert state == "fail" and detail == f"a resync is reloading app.orders {said}: a rollback now freezes a " \
                                         "half-reloaded table"


@pytest.mark.parametrize(("match_hours", "reload_hours", "reset_hours", "state", "blocks"), [
    (1, None, None, "verified", False),
    (3, 2, None, "not_verified_since_reload", True),       # a match before the reload
    (1, 2, None, "verified", False),                        # after it
    (3, None, 2, "not_verified_since_reset", True),        # a match before a checkpoint reset
    (1, 3, 2, "verified", False),                           # after both
    (2.5, 3, 1, "not_verified_since_reset", True),         # after the reload, before the reset
])
def test_a_match_counts_only_after_the_last_reload_and_reset(monkeypatch: pytest.MonkeyPatch, match_hours: float,
                                                              reload_hours: float, reset_hours: float, state: str,
                                                              blocks: bool) -> None:
    others = {k: matched(0.2) for k in Scenario().entries}          # each matched after the reset
    s = Scenario(entries={**others, "app.orders": matched(match_hours)},
                 progress=[reloaded("app.orders", reload_hours)] if reload_hours else [],
                 reset_at=NOW - timedelta(hours=reset_hours) if reset_hours else None)
    code, raw = cutback(monkeypatch, s, as_json=True)
    document = json.loads(raw)
    [orders] = [t for t in document["trust"]["tables"] if t["table"] == "app.orders"]
    assert orders["trust"] == state
    assert (code == 1) is blocks
    verified = checks(document, "verified")
    if state == "not_verified_since_reload":
        assert verified == [("fail", "1 table is not verified since its reload: app.orders")]
    elif state == "not_verified_since_reset":
        assert verified == [("fail", "1 table is not verified since the last checkpoint reset: app.orders")]
    else:
        assert [state for state, _ in verified] == ["ok"]
    if blocks:
        [check] = [c for c in document["checks"] if c["label"] == "verified"]
        assert check["commands"] == ["dfr verify --tables app.orders"]


def test_changed_since_counts_from_a_match_that_still_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    """H29: app.orders was reloaded after its match: the rows the resync wrote are not "changed
    since" it, and its row says so."""
    s = Scenario(progress=[reloaded("app.orders", 0.5)])
    _, raw = cutback(monkeypatch, s, as_json=True)
    tables = {t["table"]: t for t in json.loads(raw)["trust"]["tables"]}
    assert tables["app.orders"]["changes_since_verified"] is None and tables["app.orders"]["reload_done_at"]
    assert tables["app.customers"]["changes_since_verified"] == 7          # verified: counted from its match
    _, text = cutback(monkeypatch, Scenario(progress=[reloaded("app.orders", 0.5)]), verbose=True)
    lines = text.splitlines()
    [number] = [n for n, line in enumerate(lines) if line.startswith("  app.orders ")]
    done = NOW - timedelta(hours=0.5) + timedelta(minutes=1)
    # In 76 columns (S27) the cell goes on below its row, at its column: it made the row 80 wide.
    assert flat(lines[number]) == f"app.orders reloaded {at(done)}, - 1"
    assert lines[number + 1] == " " * lines[number].index("reloaded") + "not verified since"


def test_tables_left_out_on_purpose_are_a_note_and_a_cut_list_ends_with_its_count(
        monkeypatch: pytest.MonkeyPatch) -> None:
    excluded = [mapping(f"app.audit_{n}", Classification.EXCLUDED) for n in range(7)]
    s = Scenario()
    s.tables = [*s.tables, *excluded]
    code, text = cutback(monkeypatch, s)
    assert code == 0 and "excluded" not in text and "  ! tables" not in text
    _, verbose = cutback(monkeypatch, Scenario(tables=[*Scenario().tables, *excluded]), verbose=True)
    # The note in the full rendering (the log), without its remedy (the command is in --json).
    assert ("  · tables        7 tables are excluded from replication: app.audit_0,\n"
            "                  app.audit_1, app.audit_2, app.audit_3, app.audit_4 …\n"      # … is 2 cells
            "                  2 more\n") in verbose
    assert "more: tables" not in verbose
    _, raw = cutback(monkeypatch, Scenario(tables=[*Scenario().tables, *excluded]), as_json=True)
    [note] = [c for c in json.loads(raw)["checks"] if c["label"] == "tables"]
    assert note["state"] == "info" and note["commands"] == ["dfr status --tables --verbose"]


def test_the_backticked_tables_hint_is_a_fact(monkeypatch: pytest.MonkeyPatch) -> None:
    """H30: "`dfr tables` lists them" ran the command in a pasted line; the count is a fact now."""
    _, text = cutback(monkeypatch, Scenario(), verbose=True)
    assert "  table warnings  1 warning on 1 table (the warnings column above)" in text.splitlines() \
        and "`" not in text.replace(
        "`app`@`%`", "")
