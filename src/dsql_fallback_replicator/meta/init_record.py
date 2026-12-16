# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The init record: ``status_cache`` INIT_KEY, present while the last init had no failures (D47).

``run`` starts only after an init without failed items, so the forward CDC declaration, the baseline
and the other first-time checks gate replication. Once replication has started, a later init never
takes that away: re-running init while DSQL is down fails its DSQL items, and that must not stop the
fallback. The record also holds the digests of the configuration init checked (``config.digest``,
design D4) and the build that checked it, so the start judgement can tell a configuration init has
not checked.

After ``admin checkpoint reset`` no shard has been read, so replication looks not started. The reset
notes whether replication had started before it (RESET_KEY, ``note_reset``): a pass from before such
a reset is kept, as run was let start on it. A reset never creates the pass, and a reset noted as
made before the first start keeps none: before the first start, init's checks are the gate. A reset
without a note (made by an earlier version) keeps a pass from before it, as that version did.

The record's JSON: ``{"passed_at", "version", "build", "digests", "passed_before_reset"?,
"after_start"?, "checked_at"?}``. ``checked_at`` is when an init after the start, which keeps the
record it found, checked the configuration its ``digests`` describe.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from .. import __version__
from ..config.digest import section_digests
from ..config.model import ReplicatorConfig
from ..supervisor.gc import get_status, put_status
from ..target.db import TargetDb, as_utc
from . import checkpoint

INIT_KEY = "init"                          # the same status_cache key as before
RESET_KEY = "checkpoint_reset"             # status_cache: {"at": ..., "started_before": bool}
UNKNOWN_TIME = datetime(1970, 1, 1, tzinfo=timezone.utc)   # a record without a readable time
UNKNOWN_VERSION = "unknown"


@dataclass(frozen=True)
class InitRecord:
    passed_at: datetime                    # the pass the digests describe; UNKNOWN_TIME if not readable
    version: str
    build: Optional[str]
    digests: Mapping[str, str] = field(default_factory=dict)   # {} for a record of an earlier version
    passed_before_reset: Optional[str] = None
    after_start: bool = False


@dataclass(frozen=True)
class ResetNote:
    at: datetime
    started_before: bool


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _time(value: Any) -> Optional[datetime]:
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


def _record(value: Mapping[str, Any]) -> InitRecord:
    digests = value.get("digests")
    build = value.get("build")
    before = value.get("passed_before_reset")
    return InitRecord(
        passed_at=_time(value.get("checked_at")) or _time(value.get("passed_at")) or UNKNOWN_TIME,
        version=str(value.get("version") or UNKNOWN_VERSION),
        build=str(build) if build else None,
        digests={str(k): str(v) for k, v in digests.items()} if isinstance(digests, Mapping) else {},
        passed_before_reset=before if isinstance(before, str) else None,
        after_start=bool(value.get("after_start", False)))


def read(db: TargetDb) -> Optional[InitRecord]:
    """INIT_KEY as a record, or None when there is none (no init passed). Any stored value counts as a
    pass, as run counted it before: one without a readable time has ``passed_at`` UNKNOWN_TIME.
    The read is left in the caller's transaction."""
    value = get_status(db, INIT_KEY)
    return None if value is None else _record(value)


def pending(cfg: ReplicatorConfig, *, build: Optional[str], now: Optional[datetime] = None) -> InitRecord:
    """The record a passing init would write now (``startup_plan(as_if_init=...)``). ``cfg`` as
    configured, before ``with_cdc_stream``."""
    return InitRecord(passed_at=now or datetime.now(timezone.utc), version=__version__, build=build,
                      digests=section_digests(cfg))


def _first_pass(value: Any) -> Optional[str]:
    """The pass ``value`` (INIT_KEY's) stands for: one kept over a reset (``passed_before_reset``),
    else its own ``passed_at``."""
    try:
        return value.get("passed_before_reset") or value["passed_at"]
    except (AttributeError, KeyError, TypeError):
        return None


def _passed_before(value: Any, moment: datetime) -> bool:
    """``value`` (INIT_KEY's) records a pass from before ``moment``."""
    try:
        return datetime.fromisoformat(_first_pass(value)) < moment  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False


def reset_note(db: TargetDb) -> Optional[ResetNote]:
    """RESET_KEY, or None when no reset noted one (none was made, or an earlier version made it)."""
    value = get_status(db, RESET_KEY)
    at = _time(value.get("at")) if value is not None else None
    if value is None or at is None:
        return None
    return ResetNote(at=at, started_before=value.get("started_before") is True)


def _kept_over(db: TargetDb, stored: Any, reset: Optional[datetime]) -> bool:
    """Whether the pass ``stored`` stands for is kept over ``reset``: it came before the reset, and
    the reset noted that replication had started before it (or noted nothing: an earlier version)."""
    if reset is None or not _passed_before(stored, reset):
        return False
    note = reset_note(db)
    return note is None or note.started_before


def record_outcome(db: TargetDb, *, passed: bool, started: bool, reset: Optional[datetime],
                   cfg: ReplicatorConfig, build: Optional[str] = None) -> None:
    """Write or remove INIT_KEY after an init, and commit.

    - ``started`` (``replication_started``): the record stays. When there is none (an upgraded host),
      one is written (``after_start``). A pass writes the digests of ``cfg`` and the build into it
      (``checked_at``); a failure leaves them.
    - Not started, passed: a new record. When a reset came after a pass that is kept over it, the
      first pass's time stays in ``passed_before_reset``.
    - Not started, failed: the record goes, unless its pass is kept over the reset.

    ``cfg`` is the configuration as configured (before ``with_cdc_stream``); ``reset`` is
    ``reset_at``."""
    stored = get_status(db, INIT_KEY)
    digests = section_digests(cfg)
    if started:
        if stored is None:
            put_status(db, INIT_KEY, json.dumps({"passed_at": _now(), "version": __version__, "after_start": True,
                                                 "build": build, "digests": digests if passed else {}}))
        elif passed:
            put_status(db, INIT_KEY, json.dumps({**stored, "build": build, "digests": digests,
                                                 "checked_at": _now()}))
    elif passed:
        value: dict[str, Any] = {"passed_at": _now(), "version": __version__}
        if _kept_over(db, stored, reset):
            value["passed_before_reset"] = _first_pass(stored)
        value.update(build=build, digests=digests)
        put_status(db, INIT_KEY, json.dumps(value))
    elif not _kept_over(db, stored, reset):
        db.execute(f"DELETE FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s", (INIT_KEY,))
    db.commit()


def replication_started(db: TargetDb) -> bool:
    """A shard was consumed, or ``admin checkpoint reset`` noted that replication had started before
    it (the reset makes every shard read as not consumed). Ends with a rollback."""
    started = any(p.consumed for p in checkpoint.load_progress(db).values())
    if not started:
        note = reset_note(db)
        started = note is not None and note.started_before
    db.rollback()
    return started


def reset_at(db: TargetDb) -> Optional[datetime]:
    """The latest ``committed_at`` of the shards still at a reset position (written by ``admin
    checkpoint reset``, or by a read of run that found nothing there), or None: no shard waits at one.
    Ends with a rollback."""
    times = [r.committed_at for r in checkpoint.rows(db) if r.reset_position is not None and r.committed_at]
    db.rollback()
    return max(times) if times else None


def note_reset(db: TargetDb, *, started_before: bool, at: datetime) -> None:
    """What ``admin checkpoint reset`` notes, and commits: when, and whether replication had started
    before it. Once noted as started, a later reset keeps that: a second reset before run read
    again finds no shard consumed, but replication had started all the same."""
    note = reset_note(db)
    started_before = started_before or (note is not None and note.started_before)
    moment = as_utc(at)                    # a naive time is UTC, as MySQL's DATETIME(6) columns hold it
    assert moment is not None
    put_status(db, RESET_KEY, json.dumps({"at": moment.isoformat(), "started_before": started_before}))
    db.commit()


# --------------------------------------------------------------------------- the mode record (NC-63)

TARGET_MODE_KEY = "target_mode"


def record_target_mode(db: TargetDb, *, existing: str, host: str) -> None:
    """Every init on a database that exists now (target.existing) records it in ``status_cache``:
    teardown, ``admin state drop`` and rollback act as on such a database while it is there, even
    after the key is taken out of the configuration. No other mode removes it. Not committed: the
    outcome's commit follows."""
    put_status(db, TARGET_MODE_KEY, json.dumps({"existing": existing, "host": host, "at": _now()}))


def existing_mode(db: TargetDb, *, host: Optional[str] = None) -> Optional[str]:
    """The identifier the mode record names (``target_mode``), or None without one. ``host``: only
    a record written on that host (the endpoint init connected to, compared without case)."""
    value = get_status(db, TARGET_MODE_KEY)
    existing = value.get("existing") if value else None
    if host is not None and existing:
        there = value.get("host") if value else None
        if not isinstance(there, str) or there.lower() != host.lower():
            return None
    return str(existing) if existing else None


def effective_existing(cfg: ReplicatorConfig, db: TargetDb) -> Optional[str]:
    """The database dfr did not make that this target is (NC-63): ``target.existing``, or the mode
    record an init on such a database left. With ``target.clone_of`` set, the record counts only
    when it was written on the host the configuration names (F-09: a config.yaml edited by hand to
    a clone after an init in existing mode, which the target lock cannot see, still acts on that
    database as on one dfr did not make: never a clone's restore as another account, nor a typed
    yes for the saved triggers), so a clone made from a database that held such a record is clone
    mode as before. None when there is neither, or the record cannot be read (an older store).
    Teardown, ``admin state drop`` and rollback act on it as on a database others use."""
    if cfg.target.existing is not None:
        return cfg.target.existing
    try:
        found = existing_mode(db, host=cfg.target.host if cfg.target.clone_of is not None else None)
    except Exception:  # noqa: BLE001 - no record (an older store, no status_cache): not known as one
        found = None
    try:
        db.rollback()
    except Exception:  # noqa: BLE001 - the read is over either way
        pass
    return found
