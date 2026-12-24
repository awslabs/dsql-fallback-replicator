# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Whether each table is verified, now that reloads and checkpoint resets can come after a match.

A whole-table match (``meta/verify_log.py``) vouches for a table only as of its DSQL time, the
earliest read of its pass (``last_match_ts_ns``). A reload replaces the table's rows, and a
checkpoint reset leaves a gap in what run applied; a match from before either no longer speaks
for the table. So a table is ``verified`` only by a match whose as-of is after its last finished
reload and after the last checkpoint reset. Not ``last_match_at``: that is when the pass ended,
and a pass that followed a resync through the table and ended after the reload read part of the
table before the reload wrote it.

The states:

- ``verified``: a match counts;
- ``reloading``: a running resync holds the table; ``reload_unfinished``: a progress row is not
  done and no resync runs for it (an interrupted resync);
- ``not_verified_since_reload``, ``not_verified_since_reset``: the reload or the reset came after
  the last match (or the table was reloaded and never matched since);
- ``differs``: the last pass that recorded anything found differences after the last reload;
- ``never``: no match yet.

A purge of pending dead letters (``meta/dlq_purge``, the CLI benchmark of 2026-12-09, rank 5)
deleted changes the target never got: it counts as a reset of the tables it names (``"*"``: of
every table) at its ``at``, so the table's effective reset is the later of the two, and the state
stays ``not_verified_since_reset`` (no new value). ``TableTrust.purged`` names the purge when it
is the reason. A match as of a later DSQL time clears it, as it clears a reset, and so does a
reload that finished after it: the reload copied DSQL's rows, the purged changes with them.

Status, rollback's ``verified`` check, the trust report and continuous verification read these.
Nothing is written here.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, Optional

from ..target.db import TargetDb
from . import dlq_purge, snapshot_progress, verify_log
from .dlq_purge import Purge
from .resync_run import ResyncState

TrustState = Literal["verified", "reloading", "reload_unfinished", "not_verified_since_reload",
                     "not_verified_since_reset", "differs", "never"]
STATES: tuple[TrustState, ...] = ("verified", "reloading", "reload_unfinished", "not_verified_since_reload",
                                  "not_verified_since_reset", "differs", "never")
LISTED = 20                       # unverified tables named in the summary at most

# The key of the verifier's state(), and so of the status document's "verify" block, for the table
# being compared: {"table": str, "rows": int, "estimate": Optional[int]}, updated per chunk.
VERIFY_CURRENT = "current"

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class TableTrust:
    table: str
    state: TrustState
    last_match_at: Optional[datetime]
    last_match_ts_ns: Optional[int]     # verify_log's: the DSQL time the match is valid as of
    reload_started_at: Optional[datetime]
    reload_done_at: Optional[datetime]
    changes_after: Optional[int]        # the DSQL time (ns) the trust report's "changed since" counts from
                                        # (verify_log.changes_since): last_match_ts_ns when the state is
                                        # verified; None otherwise
    # The dead-letter purge the state is due to (``not_verified_since_reset`` because of it, not of a
    # checkpoint reset); None otherwise.
    purged: Optional[Purge] = None


def _ns(value: datetime) -> int:
    return (value - _EPOCH) // timedelta(microseconds=1) * 1000


def _standing(purge: Optional[Purge], done_at: Optional[datetime],
              reset_at: Optional[datetime]) -> Optional[Purge]:
    """The purge that moves the table's effective reset: later than the checkpoint reset, and not
    in a reload that finished after it (that reload copied DSQL's rows, the purged changes too)."""
    if purge is None or (done_at is not None and done_at >= purge.at):
        return None
    return purge if reset_at is None or purge.at > reset_at else None


def _judge(entry: Optional[verify_log.Entry], done_at: Optional[datetime],
           reset_at: Optional[datetime]) -> TrustState:
    """The state of a table with no reload in progress, its last reload finished at ``done_at``;
    ``reset_at``: its effective reset (the checkpoint reset's, or its purge's when later)."""
    if entry is not None and entry.mismatching and (done_at is None or entry.last_mismatch_at is None
                                                    or entry.last_mismatch_at > done_at):
        return "differs"
    as_of = entry.last_match_ts_ns if entry is not None else None
    after_reload = done_at is None or (as_of is not None and as_of > _ns(done_at))
    after_reset = reset_at is None or (as_of is not None and as_of > _ns(reset_at))
    if as_of is not None and after_reload and after_reset:
        return "verified"
    if not after_reload and not after_reset:
        # Both came after the match: the later one is what the operator last did.
        assert done_at is not None and reset_at is not None
        return "not_verified_since_reload" if done_at >= reset_at else "not_verified_since_reset"
    if not after_reload:
        return "not_verified_since_reload"
    if as_of is not None:
        return "not_verified_since_reset"
    return "never"


def table_states(db: TargetDb, tables: Sequence[str], *, reset_at: Optional[datetime],
                 resync: Optional[ResyncState] = None,
                 purges: Optional[Mapping[str, Purge]] = None,
                 entries: Optional[Mapping[str, verify_log.Entry]] = None) -> dict[str, TableTrust]:
    """Each of ``tables`` (DSQL keys) with its state, from ``verify_log``, ``snapshot_progress``
    and the dead-letter purge record.

    ``reset_at``: the last checkpoint reset. ``resync``: the newest resync's state
    (``resync_run.state``); a table whose progress row is not done is ``reloading`` when that
    resync runs for it, and ``reload_unfinished`` otherwise (also without ``resync``).
    ``purges``: ``dlq_purge.read``'s entries, read here when not given; a table's purge is the
    newer of its own entry and ``"*"``'s. ``entries``: ``verify_log.entries``' of ``tables``, read
    here when not given (``jobs.reloads`` reads them once for these and the tables that differ)."""
    wanted = list(dict.fromkeys(tables))
    if purges is None:
        purges = dlq_purge.read(db)
    if entries is None:
        entries = verify_log.entries(db, wanted)
    keys = set(wanted)
    rows = {p.table_key: p for p in snapshot_progress.all_progress(db) if p.table_key in keys}
    reloading = resync.reloading if resync is not None else frozenset()
    found: dict[str, TableTrust] = {}
    for table in wanted:
        entry = entries.get(table)
        progress = rows.get(table)
        started = progress.started_at if progress is not None else None
        done_at = progress.completed_at if progress is not None and progress.finished else None
        state: TrustState
        purged: Optional[Purge] = None
        if progress is not None and not progress.finished:
            state = "reloading" if table in reloading else "reload_unfinished"
        else:
            purge = _standing(dlq_purge.latest([p for p in (purges.get(table), purges.get(dlq_purge.EVERY))
                                                if p is not None]), done_at, reset_at)
            state = _judge(entry, done_at, purge.at if purge is not None else reset_at)
            purged = purge if state == "not_verified_since_reset" else None
        found[table] = TableTrust(
            table, state,
            entry.last_match_at if entry is not None else None,
            entry.last_match_ts_ns if entry is not None else None,
            started, done_at,
            entry.last_match_ts_ns if state == "verified" and entry is not None else None,
            purged)
    return found


def summary(states: Mapping[str, TableTrust]) -> dict[str, Any]:
    """Added to the status document's ``verify`` block: ``unverified`` (tables not ``verified``),
    up to ``LISTED`` of them by name, the count per state, and ``not_loaded``, the tables with no
    finished reload (in snapshot mode, the baseline is not loaded while it equals the tables).
    ``purge``, only while a dead-letter purge is the reason a table is not verified: the latest
    such purge's ``at`` and ``by``, and up to ``LISTED`` of those tables (``tables``)."""
    unverified = [t for t, s in states.items() if s.state != "verified"]
    by_state: dict[str, int] = {}
    for s in states.values():
        by_state[s.state] = by_state.get(s.state, 0) + 1
    found: dict[str, Any] = {
        "unverified": len(unverified), "unverified_tables": unverified[:LISTED],
        "by_state": {k: by_state[k] for k in STATES if k in by_state},
        "not_loaded": sum(1 for s in states.values() if s.reload_done_at is None)}
    reasons = {s.purged.key: s.purged for s in states.values() if s.purged is not None}
    if reasons:
        newest = dlq_purge.latest(reasons)
        assert newest is not None
        found["purge"] = {"at": newest.at.isoformat(), "by": newest.by,
                          "tables": [t for t, s in states.items() if s.purged is not None][:LISTED]}
    return found


def standing_purges(states: Mapping[str, TableTrust], purges: Mapping[str, Purge],
                    tables: Optional[Sequence[str]] = None) -> list[Purge]:
    """The entries of the purge record (``purges``) that still stand for one of ``tables`` (every
    table of ``states`` when None): the table is not verified, and neither a match as of a later
    DSQL time nor a reload finished after the purge cleared it. Each entry once, oldest first: the
    dead letters row and the verified check count them all, also one a later purge or reset is the
    reason for now (``TableTrust.purged`` names only the latest)."""
    found: dict[str, Purge] = {}
    for table in (states if tables is None else tables):
        state = states.get(table)
        if state is None or state.state == "verified":
            continue
        for purge in (purges.get(table), purges.get(dlq_purge.EVERY)):
            if purge is None or (state.last_match_ts_ns is not None and state.last_match_ts_ns > _ns(purge.at)):
                continue
            if state.reload_done_at is not None and state.reload_done_at >= purge.at:
                continue
            found[purge.key] = purge
    return sorted(found.values(), key=lambda p: p.at)
