# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Last-known-good per table ``_dfr_meta.verify_log`` (requirements 19-12, 19-13; design §8).

``last_match_at`` is when a whole-table check last found no difference and ``last_match_ts_ns``
the DSQL time it is valid as of (the earliest read time of that pass). Whole-table means both
passes: every DSQL row compared and every target key looked up in DSQL; a pass without the
extra-row search records no match (D91). A mismatch records its time and a JSON detail (counts,
sample keys, the key ranges of the chunks that differed).

Before D91 such a pass whose target keys did not map back to DSQL keys recorded a mismatch with
no difference in it (missing, different and extra all 0), on every pass. Nothing writes one
now. It is read as what it was: not a mismatch, but a pass after the last match that could not
search the table for target rows DSQL lacks (``unsearched_since_match``).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from ..target.db import TargetDb, as_utc

COUNTS = ("missing", "different", "extra")
# The reason for a table ``unsearched_since_match`` names: the pass before D91 did not keep one.
UNSEARCHED_BEFORE = "a pass by an earlier version could not search it; `verify` gives the reason"
# The detail's count of the differences on rows replication wrote (``TableReport.detail``, the
# 2026-12-18 redesign): a mismatch recorded before it was kept has none.
WRITTEN_DIFFERENCES = "differences_on_written_rows"


@dataclass(frozen=True)
class Entry:
    table_key: str
    last_match_at: Optional[datetime]
    last_match_ts_ns: Optional[int]
    last_mismatch_at: Optional[datetime]
    mismatch_detail: Optional[dict[str, Any]]

    @property
    def _after_match(self) -> bool:
        return self.last_mismatch_at is not None and (self.last_match_at is None
                                                      or self.last_mismatch_at > self.last_match_at)

    @property
    def _empty(self) -> bool:
        """The mismatch has every count and all are 0. Only verify before D91 wrote one."""
        detail = self.mismatch_detail
        return detail is not None and all(detail.get(k) == 0 for k in COUNTS)

    @property
    def mismatching(self) -> bool:
        """The last pass that recorded anything found differences. A detail without the counts
        is a mismatch: only one with all of them 0 is not."""
        return self._after_match and not self._empty

    @property
    def unsearched_since_match(self) -> bool:
        """The last pass recorded after the last match (or with no match) is the empty mismatch
        of verify before D91: it could not search the table for target rows DSQL lacks, so the
        match before it no longer vouches for that. A pass now records nothing in that case;
        the newest reason is in continuous verify's state (``verify.extra_rows_not_checked``)."""
        return self._after_match and self._empty

    @property
    def written_differences(self) -> Optional[int]:
        """Of the recorded mismatch's differences, how many are on rows replication wrote; None
        when the record does not say (recorded before the count was kept, or not a number). 0 is
        what status and rollback need to say "only in rows replication never wrote" (canonical 4)."""
        detail = self.mismatch_detail
        value = detail.get(WRITTEN_DIFFERENCES) if isinstance(detail, dict) else None
        return value if isinstance(value, int) and not isinstance(value, bool) else None


def unsearched(entries: Mapping[str, Entry], listed: Optional[Mapping[str, str]] = None) -> dict[str, str]:
    """Tables verify cannot search for target rows DSQL lacks, with why: ``listed`` (continuous
    verify's state, the newest reason) and the entries an earlier version left empty mismatches in."""
    found = {k: UNSEARCHED_BEFORE for k, e in entries.items() if e.unsearched_since_match}
    found.update(listed or {})
    return found


def _upsert(db: TargetDb, table_key: str, columns: dict[str, str], params: list[Any]) -> None:
    d = db.dialect
    table = d.meta("verify_log")
    names = ["table_key", *columns]
    values = ["%s", *columns.values()]
    if d.is_mysql:
        updates = ", ".join(f"{c} = new.{c}" for c in columns)
        db.execute(f"INSERT INTO {table} ({', '.join(names)}) VALUES ({', '.join(values)}) AS new "
                   f"ON DUPLICATE KEY UPDATE {updates}", [table_key, *params])
    else:
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns)
        db.execute(f"INSERT INTO {table} ({', '.join(names)}) VALUES ({', '.join(values)}) "
                   f"ON CONFLICT (table_key) DO UPDATE SET {updates}", [table_key, *params])


def record_match(db: TargetDb, table_key: str, as_of_ts_ns: int) -> None:
    _upsert(db, table_key, {"last_match_at": db.dialect.now, "last_match_ts_ns": "%s"}, [as_of_ts_ns])


def record_mismatch(db: TargetDb, table_key: str, detail: dict[str, Any]) -> None:
    _upsert(db, table_key, {"last_mismatch_at": db.dialect.now, "mismatch_detail": "%s"},
            [json.dumps(detail, default=str)[:60_000]])


def entries(db: TargetDb, table_keys: Optional[Iterable[str]] = None) -> dict[str, Entry]:
    rows = db.fetchall(f"SELECT table_key, last_match_at, last_match_ts_ns, last_mismatch_at, mismatch_detail "
                       f"FROM {db.dialect.meta('verify_log')}")
    wanted = set(table_keys) if table_keys is not None else None
    return {r[0]: Entry(r[0], as_utc(r[1]), int(r[2]) if r[2] is not None else None, as_utc(r[3]),
                        json.loads(r[4]) if r[4] else None)
            for r in rows if wanted is None or r[0] in wanted}


def changes_since(db: TargetDb, target_key: str, ts_ns: int) -> int:
    """Rows of a target table replication changed after the DSQL time ``ts_ns``: its watermarks
    (tombstones included) newer than that. From ``last_match_ts_ns``, 0 means the table is still
    as it was when it matched. Watermark GC deletes old watermarks, so the count is complete only
    for a ``ts_ns`` newer than its cutoff. ``target_key`` is the target's table, not the DSQL
    key ``verify_log`` uses."""
    row = db.fetchone(f"SELECT count(*) FROM {db.dialect.meta('watermark')} WHERE table_key = %s AND ts_ns > %s",
                      (target_key, ts_ns))
    return int(row[0]) if row else 0
