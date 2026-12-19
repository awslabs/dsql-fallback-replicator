# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Rollback reads the dead-letter purge record (the CLI benchmark of 2026-12-09, rank 5; batch B's
D16-D19).

A purge of pending dead letters deletes changes the target never got. It left no trace: the dead
letters check said "none pending" and the verified check "matched DSQL" for the table that lacks
them. Now the purge is recorded (``meta/dlq_purge``) and read by trust: a table is not verified
since its purge until it matches DSQL again. The dead letters row names the purge, the verified
check lists the purged tables apart from the reset ones (``--force`` accepts it and records it),
and a purge between the first look and the freeze is worse (the count went down), even with
``--force``.
"""

from __future__ import annotations

import json
from datetime import timedelta

import pytest

from dsql_fallback_replicator.meta.dlq_purge import EVERY, Purge

from .test_cutback_output import NOW, Scenario, at, checks, cutback, flat, matched, screen_problems

REASON_TEXT = "DSQL incident INC-1"
PURGED_AT = NOW - timedelta(minutes=30)          # after app.orders' match (an hour ago)
ALICES = Purge("app.orders", PURGED_AT, "alice", 3, 1, 2)


def purged(*entries: Purge, later: tuple[Purge, ...] = ()) -> Scenario:
    """The record at the first look (``entries``) and right before the freeze (``later`` added)."""
    first = {p.key: p for p in entries}
    return Scenario(purges=(first, {**first, **{p.key: p for p in later}}), changes_at="recheck")


def test_a_purge_since_the_match_fails_the_verified_check_with_the_purge_named(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """app.orders matched an hour ago, alice purged 3 of its pending dead letters half an hour
    ago: none is pending, and the table is not verified since. Each row says so, and the remedy
    is the reset's: verify it."""
    code, raw = cutback(monkeypatch, purged(ALICES), as_json=True)
    document = json.loads(raw)
    assert code == 1
    assert checks(document, "dead letters") == [("ok", f"none pending; 3 purged unapplied {at(PURGED_AT)} by alice")]
    assert checks(document, "verified") == [
        ("fail", f"1 table is not verified since the dead-letter purge at {at(PURGED_AT)} by alice (3 changes never "
                 "applied): app.orders")]
    [check] = [c for c in document["checks"] if c["label"] == "verified"]
    assert check["action"] == "verify it" and check["commands"] == ["dfr verify --tables app.orders"]
    # The trust report keeps the state's value (no new one) and names the purge in its summary.
    [orders] = [t for t in document["trust"]["tables"] if t["table"] == "app.orders"]
    assert orders["trust"] == "not_verified_since_reset"
    assert document["trust"]["summary"]["purge"] == {"at": PURGED_AT.isoformat(), "by": "alice",
                                                     "tables": ["app.orders"]}
    _, text = cutback(monkeypatch, purged(ALICES))
    # On the screen (G10-01): one row with the tables not verified yet; the purge in the log.
    assert text == ("dry run: a rollback now would be refused (1 of 4 tables not proven equal)\n"
                    "  ✗ 1 table is not verified yet (verification is running)\n"
                    "\n"
                    "next: [host] wait until every table is verified:\n"
                    "    dfr status --wait\n")
    assert screen_problems(text) == []
    _, verbose = cutback(monkeypatch, purged(ALICES), verbose=True)
    assert (f"✗ verified 1 table is not verified since the dead-letter purge at {at(PURGED_AT)} by alice (3 "
            "changes never applied): app.orders") in " ".join(verbose.split())
    assert f"✓ dead letters none pending; 3 purged unapplied {at(PURGED_AT)} by alice" in flat(verbose)
    # The trust table's cell, wrapped at its pieces: "08:19 UTC, before the" / "dead-letter purge".
    lines = verbose.splitlines()
    [row] = [n for n, line in enumerate(lines) if line.startswith("  app.orders ")]
    assert "UTC, before the " in lines[row] and lines[row + 1].strip() == "dead-letter purge"
    assert "before the last reset" not in verbose
    assert screen_problems(verbose) == []


def test_pending_dead_letters_and_a_purge_are_one_row(monkeypatch: pytest.MonkeyPatch) -> None:
    s = purged(ALICES)
    s.dlq = (2, 2)
    _, raw = cutback(monkeypatch, s, as_json=True)
    assert checks(json.loads(raw), "dead letters") == [
        ("fail", f"2 records were not applied; 3 more purged unapplied {at(PURGED_AT)} by alice")]


def test_several_purges_name_the_last_and_every_table_for_one_without_a_table(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """A dead letter whose table did not map back counts for every table ("*"): each is not
    verified since; the count adds up, and the last purge is named."""
    later = Purge(EVERY, NOW - timedelta(minutes=10), "bob", 2)
    _, raw = cutback(monkeypatch, purged(ALICES, later), as_json=True)
    document = json.loads(raw)
    when = at(later.at)
    assert checks(document, "dead letters") == [("ok", f"none pending; 5 purged unapplied, the last {when} by bob")]
    assert checks(document, "verified") == [
        ("fail", f"4 tables are not verified since a dead-letter purge, the last at {when} by bob (5 changes never "
                 "applied): app.customers, app.items, app.orders, app.payments")]


def test_a_match_after_the_purge_or_a_purge_before_it_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    """app.orders matched 10 minutes ago, as of then: the purge 30 minutes ago is in it."""
    s = purged(ALICES)
    s.entries = {**s.entries, "app.orders": matched(10 / 60)}
    _, raw = cutback(monkeypatch, s, as_json=True)
    document = json.loads(raw)
    assert [state for state, _ in checks(document, "verified")] == ["ok"]
    assert "purge" not in document["trust"]["summary"]
    # The dead letters row names only a purge that still stands.
    assert checks(document, "dead letters") == [("ok", "none pending")]


def test_force_accepts_the_purged_table_and_records_it(monkeypatch: pytest.MonkeyPatch) -> None:
    s = purged(ALICES)
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 0 and s.freezes == 1 and document["forced"] and not document["refused"]
    assert [state for state, _ in checks(document, "verified")] == ["fail"]
    assert any(c["label"] == "verified" for c in s.applies[-1][2]["checks"])     # in the rollback's record


@pytest.mark.parametrize(("pending", "force"), [(3, True), (0, False), (0, True)])
def test_a_purge_between_the_look_and_the_freeze_refuses(monkeypatch: pytest.MonkeyPatch, pending: int,
                                                         force: bool) -> None:
    """bob purged 3 dead letters of app.orders right before the freeze. 3 pending accepted with
    --force are 0 then: the count went down, which reads as better; the purge is worse (D19). A
    purge of none the first look saw pending (one the application dead-lettered meanwhile) as
    well, with --force or without."""
    bobs = Purge("app.orders", NOW - timedelta(minutes=1), "bob", 3)

    def scenario() -> Scenario:
        s = purged(later=(bobs,))
        s.dlq = (pending, 0)
        return s

    s = scenario()
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=force, reason=REASON_TEXT)
    document = json.loads(raw)
    assert code == 1 and s.freezes == 0 and document["refused"] and document["actions"] == []
    assert ("fail", f"now: 3 dead letters purged unapplied since the checks: by bob at {at(bobs.at)}") \
        in checks(document, "dead letters")
    s = scenario()
    code, text = cutback(monkeypatch, s, "apply", force=force, reason=REASON_TEXT)
    assert code == 1 and s.freezes == 0
    assert text.splitlines()[:2] == ["refused: 1 check got worse during the checks",
                                     "  ✗ 3 dead letters purged unapplied since the checks"]
    assert screen_problems(text) == []


def test_an_older_purge_counted_again_is_not_worse(monkeypatch: pytest.MonkeyPatch) -> None:
    """The record the first look read, unchanged at the freeze: not worse; --force accepted it."""
    s = purged(ALICES)
    code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=True, reason=REASON_TEXT)
    assert code == 0 and s.freezes == 1 and not json.loads(raw)["refused"]
