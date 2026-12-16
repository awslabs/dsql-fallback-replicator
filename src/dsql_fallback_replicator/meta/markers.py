# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Markers derived from ``cutback_log`` (design D6): whether the target waits for a return to DSQL.

After ``admin state unfreeze`` the target holds the application's writes, and the DSQL changes still
in Kinesis would be applied over them. Every table has to be loaded from DSQL again first: the
target waits for a return to DSQL from the newest ``unfreeze`` row until a ``rebaselined`` row
follows it (``admin resync --all`` finished). ``admin state reset`` keeps ``cutback_log``, so the
marker outlives it, and no schema change is needed: ``kind`` is text (VARCHAR(16) on MySQL).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from ..target.db import TargetDb
from . import cutback_log

REBASELINED = "rebaselined"                # cutback_log kind; MySQL VARCHAR(16) holds it


@dataclass(frozen=True)
class ReturnToDsql:
    unfrozen_at: datetime
    by: Optional[str]
    reason: Optional[str]


def _text(report: Any, *keys: str) -> Optional[str]:
    if not isinstance(report, dict):
        return None
    for key in keys:
        value = report.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def return_to_dsql(db: TargetDb) -> Optional[ReturnToDsql]:
    """The newest ``unfreeze`` row of ``cutback_log`` with no later ``rebaselined`` row, or None.
    Rows count from when they were written, finished or not. ``unfrozen_at`` is when the row was
    started, just after the freeze was lifted: a time to read Kinesis from is better early than
    late. The read is left in the caller's transaction."""
    unfrozen = cutback_log.last(db, cutback_log.UNFREEZE, finished=False)
    if unfrozen is None:
        return None
    rebaselined = cutback_log.last(db, REBASELINED, finished=False)
    if rebaselined is not None and rebaselined.id > unfrozen.id:
        return None
    return ReturnToDsql(unfrozen_at=unfrozen.started_at,
                        by=_text(unfrozen.report, "unfrozen_by", "by"),
                        reason=_text(unfrozen.report, "reason", "unfreeze_reason"))


def record_rebaselined(db: TargetDb, *, by: str, tables: int) -> None:
    """Write the ``rebaselined`` row, and commit: ``admin resync --all`` loaded every table from DSQL
    again, with nothing held (the resync calls it only then)."""
    cutback_log.record(db, REBASELINED, {"by": by, "tables": tables})
