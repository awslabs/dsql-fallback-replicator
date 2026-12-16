# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The fingerprints run publishes, and the refresh requests a resync writes and run answers."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dsql_fallback_replicator.mapping.fingerprint import fingerprints
from dsql_fallback_replicator.meta import run_mapping

from .test_fingerprint import mappings
from .test_snapshot_progress import SqliteDb

T0 = datetime(2026, 12, 2, 12, 0, 10, 123456, tzinfo=timezone.utc)


@pytest.fixture
def db() -> Any:
    return SqliteDb()


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[datetime]:
    times = [T0]
    monkeypatch.setattr(run_mapping, "_now", lambda: times[0])
    return times


def test_nothing_published_reads_none(db: Any) -> None:
    assert run_mapping.published(db) is None
    assert run_mapping.pending_request(db) is None


def test_published_reads_what_run_published(db: Any, clock: list[datetime]) -> None:
    current = mappings()
    run_mapping.publish(db, current, owner="host-1:4242")
    assert db.commits == 0                       # the caller commits
    found = run_mapping.published(db)
    assert found is not None
    assert (found.at, found.owner, dict(found.fingerprints)) == (T0, "host-1:4242", fingerprints(current))
    assert list(found.fingerprints) == ["app.orders"]
    # A later publish replaces it.
    clock[0] = T0 + timedelta(minutes=10)
    run_mapping.publish(db, mappings(qty_type="numeric"), owner="host-1:4242")
    later = run_mapping.published(db)
    assert later is not None and later.at == clock[0]
    assert later.fingerprints != found.fingerprints


def test_a_request_is_pending_until_acknowledged(db: Any, clock: list[datetime]) -> None:
    at = run_mapping.request_refresh(db, by="ssm-user")
    assert at == T0 and db.commits == 1           # it commits: run must see it
    assert run_mapping.pending_request(db) == T0
    clock[0] = T0 + timedelta(seconds=30)
    run_mapping.acknowledge(db, at)
    assert run_mapping.pending_request(db) is None
    value = db.fetchone("SELECT value_json FROM _dfr_meta.status_cache WHERE cache_key = %s",
                        (run_mapping.REFRESH_REQUEST_KEY,))
    assert '"by": "ssm-user"' in value[0] and clock[0].isoformat() in value[0]


def test_acknowledging_an_older_request_leaves_a_newer_one_pending(db: Any, clock: list[datetime]) -> None:
    first = run_mapping.request_refresh(db, by="ssm-user")
    clock[0] = T0 + timedelta(seconds=5)
    second = run_mapping.request_refresh(db, by="ops")
    run_mapping.acknowledge(db, first)            # run refreshed for the first one only
    assert run_mapping.pending_request(db) == second
    run_mapping.acknowledge(db, second)
    assert run_mapping.pending_request(db) is None


def test_acknowledge_without_a_request_does_nothing(db: Any) -> None:
    run_mapping.acknowledge(db, T0)
    assert run_mapping.pending_request(db) is None
    assert db.fetchone("SELECT count(*) FROM _dfr_meta.status_cache") == (0,)


def test_acknowledge_writes_only_over_the_record_it_read(db: Any, clock: list[datetime],
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    """A request written between acknowledge's read and its write stays pending."""
    first = run_mapping.request_refresh(db, by="ssm-user")
    read = run_mapping._request

    def read_then_newer(target: Any) -> Any:
        found = read(target)
        clock[0] = T0 + timedelta(seconds=1)
        run_mapping.request_refresh(target, by="ops")
        return found

    monkeypatch.setattr(run_mapping, "_request", read_then_newer)
    run_mapping.acknowledge(db, first)
    monkeypatch.setattr(run_mapping, "_request", read)
    assert run_mapping.pending_request(db) == T0 + timedelta(seconds=1)
