# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The mapping run applies changes with, as a resync must see it, and the requests to refresh it.

A resync writes each row with ``ts_ns = T`` and leaves every change after T to run. If run maps
the table differently (an older mapping, before a column was added), those changes are dropped
or written without the new columns, and nothing repairs them. So:

- run publishes the fingerprints of its replicable tables (``mapping/fingerprint.py``) under
  ``run_mapping`` once it holds the lease, and again after every mapping it adopts;
- a resync, or ``admin mapping refresh``, that finds a different fingerprint writes a request under
  ``mapping_refresh_request``; run's status job answers it with a forced catalog refresh, then
  acknowledges it;
- the resync waits for run's fingerprint to equal its own.

Both records live in ``_dfr_meta.status_cache``. These functions only read and write them; the
callers decide what to do.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from ..mapping.fingerprint import fingerprints
from ..mapping.model import MappingSet
from ..supervisor.gc import get_status, put_status
from ..target.db import TargetDb

RUN_MAPPING_KEY = "run_mapping"                    # {"at", "owner", "fingerprints": {table: fingerprint}}
REFRESH_REQUEST_KEY = "mapping_refresh_request"    # {"at", "by", "acknowledged_at"}


@dataclass(frozen=True)
class Published:
    at: datetime
    owner: str                                     # the lease owner that published it
    fingerprints: Mapping[str, str]


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def publish(db: TargetDb, mappings: MappingSet, *, owner: str) -> None:
    """Record the fingerprints run applies changes with. The caller commits."""
    put_status(db, RUN_MAPPING_KEY, json.dumps({"at": _now().isoformat(), "owner": owner,
                                                "fingerprints": fingerprints(mappings)}))


def published(db: TargetDb) -> Optional[Published]:
    value = get_status(db, RUN_MAPPING_KEY)
    if value is None:
        return None
    at = _time(value.get("at"))
    prints = value.get("fingerprints")
    if at is None or not isinstance(prints, dict):
        return None
    return Published(at, str(value.get("owner") or ""), {str(k): str(v) for k, v in prints.items()})


def request_refresh(db: TargetDb, *, by: str) -> datetime:
    """Ask run to refresh its mapping. Commits; returns the request's time. A newer request
    replaces an older one: run answers only the newest."""
    at = _now()
    put_status(db, REFRESH_REQUEST_KEY, json.dumps({"at": at.isoformat(), "by": by, "acknowledged_at": None}))
    db.commit()
    return at


def _request(db: TargetDb) -> Optional[tuple[str, dict[str, Any]]]:
    row = db.fetchone(f"SELECT value_json FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s",
                      (REFRESH_REQUEST_KEY,))
    if row is None:
        return None
    try:
        value = json.loads(row[0])
    except ValueError:
        return None
    return (row[0], value) if isinstance(value, dict) else None


def pending_request(db: TargetDb) -> Optional[datetime]:
    """The time of a request run has not acknowledged, or None."""
    found = _request(db)
    if found is None:
        return None
    value = found[1]
    if value.get("acknowledged_at"):
        return None
    return _time(value.get("at"))


def acknowledge(db: TargetDb, requested_at: datetime) -> None:
    """Mark the request of ``requested_at`` answered. A newer request written since stays pending:
    the update applies only while the record is still the one read. The caller commits."""
    found = _request(db)
    if found is None:
        return
    text, value = found
    if value.get("acknowledged_at") or _time(value.get("at")) != requested_at.astimezone(timezone.utc):
        return
    value = {**value, "acknowledged_at": _now().isoformat()}
    d = db.dialect
    db.execute(f"UPDATE {d.meta('status_cache')} SET value_json = %s, updated_at = {d.now} "
               "WHERE cache_key = %s AND value_json = %s", (json.dumps(value), REFRESH_REQUEST_KEY, text))
