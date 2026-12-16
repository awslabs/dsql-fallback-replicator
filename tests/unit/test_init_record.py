# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The init record (INIT_KEY): written, read and kept as init did, plus the digests of the
configuration it checked and the build; and the reset note that says whether replication had
started before ``admin checkpoint reset``."""

from __future__ import annotations

import copy
import itertools
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import __version__
from dsql_fallback_replicator.config.digest import section_digests
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.meta import checkpoint, init_record
from dsql_fallback_replicator.meta.init_record import INIT_KEY, RESET_KEY, InitRecord
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.supervisor.gc import get_status, put_status
from dsql_fallback_replicator.target.dialect import MYSQL, POSTGRESQL

from .conftest import _MINIMAL

NOW = datetime(2026, 12, 2, 9, 0, tzinfo=timezone.utc)
STAMP = "2026-12-02T09:00:00+00:00"
NEW_KEYS = ("digests", "build", "checked_at")


class StatusDb:
    """``status_cache`` in memory, through the SQL ``get_status``, ``put_status`` and init send."""

    def __init__(self, status: Optional[dict[str, Any]] = None, dialect: Any = POSTGRESQL) -> None:
        self.status = {k: json.dumps(v) for k, v in (status or {}).items()}
        self.dialect = dialect
        self.sql: list[str] = []
        self.commits = self.rollbacks = 0

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        self.sql.append(sql)
        assert sql.startswith("SELECT value_json FROM") and "status_cache" in sql, sql
        value = self.status.get(params[0])
        return [(value,)] if value is not None else []

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params: Any = ()) -> int:
        self.sql.append(sql)
        assert "status_cache" in sql, sql
        if sql.startswith("INSERT"):
            self.status[params[0]] = params[1]
            return 1
        assert sql.startswith("DELETE"), sql
        return 1 if self.status.pop(params[0], None) is not None else 0

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def value(self, key: str = INIT_KEY) -> Optional[dict[str, Any]]:
        text = self.status.get(key)
        return None if text is None else json.loads(text)


def cfg(**baseline: Any) -> ReplicatorConfig:
    data = copy.deepcopy(_MINIMAL)
    data["baseline"] = baseline
    return ReplicatorConfig.model_validate(data)


class _Before:
    """``cli/init_cmd.py``'s own record functions at ``aa4bdda``, which init_record replaced (init_cmd
    uses it from wave 2 on): the equivalence tests below compare with them."""

    @staticmethod
    def _now() -> str:
        return STAMP

    @staticmethod
    def _first_pass(value: Any) -> Optional[str]:
        try:
            return value.get("passed_before_reset") or value["passed_at"]
        except (AttributeError, KeyError, TypeError):
            return None

    @staticmethod
    def _passed_before(value: Any, moment: datetime) -> bool:
        try:
            return datetime.fromisoformat(_Before._first_pass(value)) < moment  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return False

    @staticmethod
    def record_outcome(db: Any, *, passed: bool, started: bool, reset: Optional[datetime] = None) -> None:
        if started:
            if get_status(db, INIT_KEY) is None:
                put_status(db, INIT_KEY, json.dumps({"passed_at": _Before._now(), "version": __version__,
                                                     "after_start": True}))
        elif passed:
            value: dict[str, Any] = {"passed_at": _Before._now(), "version": __version__}
            if reset is not None:
                stored = get_status(db, INIT_KEY)
                if _Before._passed_before(stored, reset):
                    value["passed_before_reset"] = _Before._first_pass(stored)
            put_status(db, INIT_KEY, json.dumps(value))
        elif reset is None or not _Before._passed_before(get_status(db, INIT_KEY), reset):
            db.execute(f"DELETE FROM {db.dialect.meta('status_cache')} WHERE cache_key = %s", (INIT_KEY,))
        db.commit()

    @staticmethod
    def replication_started(db: Any) -> bool:
        started = any(p.consumed for p in checkpoint.load_progress(db).values())
        db.rollback()
        return started

    @staticmethod
    def reset_at(db: Any) -> Optional[datetime]:
        times = [r.committed_at for r in checkpoint.rows(db) if r.reset_position is not None and r.committed_at]
        db.rollback()
        return max(times) if times else None


init_cmd = _Before


@pytest.fixture(autouse=True)
def frozen_now(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(init_record, "_now", lambda: STAMP)


def shards(monkeypatch: pytest.MonkeyPatch, *, consumed: bool) -> None:
    progress = {"s": ShardProgress("s", sequence_number="49" if consumed else None)}
    monkeypatch.setattr(checkpoint, "load_progress", lambda db: progress)


# --------------------------------------------------------------------------- write and read


@pytest.mark.parametrize("dialect", [POSTGRESQL, MYSQL])
def test_a_pass_is_written_and_read_back(dialect: Any) -> None:
    db = StatusDb(dialect=dialect)
    init_record.record_outcome(db, passed=True, started=False, reset=None, cfg=cfg(), build="7f3e2a1c9b04")
    assert db.commits == 1
    assert db.value() == {"passed_at": STAMP, "version": __version__, "build": "7f3e2a1c9b04",
                          "digests": section_digests(cfg())}
    record = init_record.read(db)  # type: ignore[arg-type]
    assert record == InitRecord(passed_at=NOW, version=__version__, build="7f3e2a1c9b04",
                                digests=section_digests(cfg()), passed_before_reset=None, after_start=False)
    assert record == init_record.pending(cfg(), build="7f3e2a1c9b04", now=NOW)


def test_pending_is_what_a_pass_would_write_now() -> None:
    record = init_record.pending(cfg(mode="snapshot"), build=None)
    assert record.build is None and record.version == __version__ and not record.after_start
    assert record.digests == section_digests(cfg(mode="snapshot")) != section_digests(cfg())
    assert abs(record.passed_at - datetime.now(timezone.utc)) < timedelta(seconds=5)
    assert record.passed_before_reset is None


def test_no_record_reads_as_none() -> None:
    assert init_record.read(StatusDb()) is None  # type: ignore[arg-type]


@pytest.mark.parametrize(("stored", "expected"), [
    ({"passed_at": "2026-12-01T05:20:00+00:00", "version": "0.1.0"},
     InitRecord(datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc), "0.1.0", None, {})),
    ({"passed_at": "2026-12-01T05:20:00+00:00", "version": "0.1.0", "after_start": True,
      "passed_before_reset": "2026-11-30T01:00:00+00:00"},
     InitRecord(datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc), "0.1.0", None, {},
                passed_before_reset="2026-11-30T01:00:00+00:00", after_start=True)),
    # What the integration tests write to let run start: still a pass, of unknown time.
    ({}, InitRecord(init_record.UNKNOWN_TIME, init_record.UNKNOWN_VERSION, None, {})),
    ({"passed_at": "yesterday", "digests": ["not", "a", "mapping"], "build": ""},
     InitRecord(init_record.UNKNOWN_TIME, init_record.UNKNOWN_VERSION, None, {})),
    ({"passed_at": "2026-12-01T05:20:00", "version": "0.1.0", "digests": {"source": "ab"}},  # naive: UTC
     InitRecord(datetime(2026, 12, 1, 5, 20, tzinfo=timezone.utc), "0.1.0", None, {"source": "ab"})),
])
def test_a_record_of_an_earlier_version_reads_without_digests(stored: dict[str, Any],
                                                               expected: InitRecord) -> None:
    assert init_record.read(StatusDb({INIT_KEY: stored})) == expected  # type: ignore[arg-type]


def test_a_pass_after_the_start_records_the_configuration_it_checked() -> None:
    """After the start the record stays (a later init never takes the start away), but a pass
    records what it checked, so the start judgement stops asking for init."""
    first = {"passed_at": "2026-12-01T05:20:00+00:00", "version": "0.1.0"}
    db = StatusDb({INIT_KEY: first})
    changed = cfg(mode="snapshot")
    init_record.record_outcome(db, passed=False, started=True, reset=None, cfg=changed, build="b2")
    assert db.value() == first                                        # a failure checked nothing
    init_record.record_outcome(db, passed=True, started=True, reset=None, cfg=changed, build="b2")
    assert db.value() == {**first, "build": "b2", "digests": section_digests(changed), "checked_at": STAMP}
    record = init_record.read(db)  # type: ignore[arg-type]
    assert record is not None and record.passed_at == NOW and record.digests == section_digests(changed)
    assert record.version == "0.1.0"                                  # the first pass's, as before


@pytest.mark.parametrize("passed", [True, False])
def test_an_upgraded_host_gets_a_record_after_the_start(passed: bool) -> None:
    db = StatusDb()
    init_record.record_outcome(db, passed=passed, started=True, reset=None, cfg=cfg(), build=None)
    assert db.value() == {"passed_at": STAMP, "version": __version__, "after_start": True, "build": None,
                          "digests": section_digests(cfg()) if passed else {}}
    assert db.commits == 1


def test_a_failed_init_before_the_start_takes_the_pass_away() -> None:
    db = StatusDb({INIT_KEY: {"passed_at": "2026-12-01T05:20:00+00:00"}})
    init_record.record_outcome(db, passed=False, started=False, reset=None, cfg=cfg())
    assert db.value() is None and db.commits == 1


# --------------------------------------------------------------------------- resets


def test_note_reset_and_replication_started(monkeypatch: pytest.MonkeyPatch) -> None:
    db = StatusDb()
    shards(monkeypatch, consumed=False)
    assert init_record.replication_started(db) is False  # type: ignore[arg-type]
    assert init_record.reset_note(db) is None  # type: ignore[arg-type]
    init_record.note_reset(db, started_before=False, at=NOW)  # type: ignore[arg-type]
    assert db.value(RESET_KEY) == {"at": STAMP, "started_before": False} and db.commits == 1
    assert init_record.replication_started(db) is False  # type: ignore[arg-type]
    init_record.note_reset(db, started_before=True, at=NOW + timedelta(hours=1))  # type: ignore[arg-type]
    assert init_record.replication_started(db) is True  # type: ignore[arg-type]
    # A second reset before run read again finds nothing consumed: replication had started all the same.
    later = datetime(2026, 12, 2, 19, 0, tzinfo=timezone(timedelta(hours=9)))
    init_record.note_reset(db, started_before=False, at=later)  # type: ignore[arg-type]
    assert db.value(RESET_KEY) == {"at": "2026-12-02T10:00:00+00:00", "started_before": True}
    assert init_record.reset_note(db) == init_record.ResetNote(NOW + timedelta(hours=1), True)  # type: ignore[arg-type]
    assert init_record.replication_started(db) is True  # type: ignore[arg-type]
    assert db.rollbacks == 4                                            # each check ends its read


def test_a_consumed_shard_is_a_start(monkeypatch: pytest.MonkeyPatch) -> None:
    shards(monkeypatch, consumed=True)
    assert init_record.replication_started(StatusDb()) is True  # type: ignore[arg-type]


def test_a_naive_reset_time_is_utc_whatever_the_host_s_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """MySQL's DATETIME(6) columns hold UTC as naive values: a reset time read from one is UTC, not
    the host's local time."""
    if not hasattr(time, "tzset"):
        pytest.skip("no time.tzset on this platform")
    monkeypatch.setenv("TZ", "Asia/Seoul")
    time.tzset()
    try:
        db = StatusDb()
        init_record.note_reset(db, started_before=False, at=datetime(2026, 12, 2, 9, 0))  # type: ignore[arg-type]
        assert db.value(RESET_KEY) == {"at": STAMP, "started_before": False}
    finally:
        monkeypatch.undo()                                # the zone back before tzset reads it again
        time.tzset()


def test_a_note_without_a_time_is_no_note(monkeypatch: pytest.MonkeyPatch) -> None:
    shards(monkeypatch, consumed=False)
    db = StatusDb({RESET_KEY: {"started_before": True}})
    assert init_record.reset_note(db) is None  # type: ignore[arg-type]
    assert init_record.replication_started(db) is False  # type: ignore[arg-type]
    db = StatusDb({RESET_KEY: {"at": STAMP, "started_before": "yes"}})
    assert init_record.reset_note(db) == init_record.ResetNote(NOW, False)  # type: ignore[arg-type]


BEFORE = {"passed_at": "2026-12-01T09:00:00+00:00", "version": "0.1.0"}
RESET = NOW - timedelta(hours=1)


@pytest.mark.parametrize(("note", "kept"), [
    (None, True),                                       # a reset of an earlier version: as before
    ({"at": RESET.isoformat(), "started_before": True}, True),
    ({"at": RESET.isoformat(), "started_before": False}, False),
])
def test_a_pass_is_kept_over_a_reset_only_when_replication_had_started(note: Optional[dict[str, Any]],
                                                                       kept: bool) -> None:
    """Before the first start, init's checks are the gate: a reset then keeps no pass."""
    status: dict[str, Any] = {INIT_KEY: BEFORE, **({RESET_KEY: note} if note else {})}
    db = StatusDb(status)
    init_record.record_outcome(db, passed=False, started=False, reset=RESET, cfg=cfg())
    assert (db.value() == BEFORE) is kept
    db = StatusDb(status)
    init_record.record_outcome(db, passed=True, started=False, reset=RESET, cfg=cfg())
    assert db.value()["passed_at"] == STAMP  # type: ignore[index]
    assert db.value().get("passed_before_reset") == (BEFORE["passed_at"] if kept else None)  # type: ignore[union-attr]


def test_a_reset_never_creates_the_pass() -> None:
    db = StatusDb({RESET_KEY: {"at": RESET.isoformat(), "started_before": True}})
    init_record.record_outcome(db, passed=False, started=False, reset=RESET, cfg=cfg())
    assert db.value() is None


def test_reset_at_is_when_the_reset_rows_were_written(monkeypatch: pytest.MonkeyPatch) -> None:
    def row(shard: str, position: Optional[str], committed: datetime) -> checkpoint.CheckpointRow:
        return checkpoint.CheckpointRow(shard, (), None if position else "49", None, None, None, False, None,
                                        committed, position, committed if position else None)

    rows = [row("a", "trim-horizon", NOW - timedelta(hours=2)), row("b", "at-timestamp", NOW - timedelta(hours=1)),
            row("c", None, NOW)]
    db = StatusDb()
    for given in (rows, rows[2:], []):
        monkeypatch.setattr(checkpoint, "rows", lambda d, given=given: given)
        assert init_record.reset_at(db) == init_cmd.reset_at(db)  # type: ignore[arg-type]
    monkeypatch.setattr(checkpoint, "rows", lambda d: rows)
    assert init_record.reset_at(db) == NOW - timedelta(hours=1)  # type: ignore[arg-type]
    assert db.rollbacks == 7                                            # each read ends with one, as init's did


# --------------------------------------------------------------------------- the same as init's own


STORED = [None, BEFORE, {"passed_at": "2026-12-02T08:30:00+00:00"},
          {"passed_at": "2026-12-02T08:30:00+00:00", "passed_before_reset": "2026-12-01T09:00:00+00:00"},
          {"passed": "no time"}, {"passed_at": "2026-12-01T09:00:00+00:00", "after_start": True}]


@pytest.mark.parametrize(("stored", "passed", "started", "reset"),
                         list(itertools.product(STORED, [True, False], [True, False], [None, RESET])))
def test_record_outcome_is_init_s_own_plus_the_digests_and_the_build(
        stored: Optional[dict[str, Any]], passed: bool, started: bool, reset: Optional[datetime]) -> None:
    """On the same fakes, with no reset note (what init's own version knew), the record has the
    same values as init's own record_outcome writes, plus the digests and the build."""
    status = {INIT_KEY: stored} if stored is not None else {}
    theirs, ours = StatusDb(status), StatusDb(status)
    init_cmd.record_outcome(theirs, passed=passed, started=started, reset=reset)  # type: ignore[arg-type]
    init_record.record_outcome(ours, passed=passed, started=started, reset=reset,  # type: ignore[arg-type]
                               cfg=cfg(), build="b1")
    old, new = theirs.value(), ours.value()
    assert (old is None) == (new is None)
    assert theirs.commits == ours.commits == 1
    if new is None:
        return
    assert {k: v for k, v in new.items() if k not in NEW_KEYS} == old
    if new != old:                                       # what was written carries the digests and the build
        assert new["build"] == "b1"
        assert new["digests"] == (section_digests(cfg()) if passed else {})


def test_replication_started_is_init_s_own_without_a_note(monkeypatch: pytest.MonkeyPatch) -> None:
    for consumed in (True, False):
        shards(monkeypatch, consumed=consumed)
        db = StatusDb()
        ours, theirs = init_record.replication_started(db), init_cmd.replication_started(db)  # type: ignore[arg-type]
        assert ours is theirs is consumed
