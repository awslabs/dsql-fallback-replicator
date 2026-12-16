# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A target catalog refresh that fails after the target rejected a column or table (17-11-2; design §4, §5.3).

A driver error, a lost connection or a replicator error is logged and gives no rebuilt
batch; the Applier then stops with "the target catalog could not be re-read" and the
rejected column or table. A trigger guard keeps its own error, and a bug is not hidden.
"""

from __future__ import annotations

import logging

import mysql.connector
import psycopg
import pytest

from dsql_fallback_replicator.apply.batch import Batch
from dsql_fallback_replicator.apply.replication import Replication
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.target.triggers import TriggerGuardError


class _FailingRefresher:
    def __init__(self, exc: BaseException) -> None:
        self.exc = exc
        self.calls = 0

    def refresh(self, **_: object) -> None:
        self.calls += 1
        raise self.exc


def _replication(exc: BaseException) -> Replication:
    r = object.__new__(Replication)      # only refresher and log are used on this path
    r.refresher = _FailingRefresher(exc)  # type: ignore[assignment]
    r.log = logging.getLogger("test_catalog_error")
    return r


@pytest.mark.parametrize("exc", [
    psycopg.OperationalError("server closed the connection"),
    mysql.connector.errors.InterfaceError("Lost connection to MySQL server"),
    OSError("network is unreachable"),
    TimeoutError("timed out"),
    ReplicatorError("target catalog unreadable"),
], ids=type)
def test_a_failed_refresh_leaves_the_batch_as_it_is(exc: BaseException, caplog: pytest.LogCaptureFixture) -> None:
    r = _replication(exc)
    with caplog.at_level(logging.WARNING, logger="test_catalog_error"):
        assert r._catalog_error(Batch(shard_id="s", entries=())) is None
    assert r.refresher.calls == 1  # type: ignore[union-attr]
    assert "target catalog refresh failed" in caplog.text


@pytest.mark.parametrize("exc", [TriggerGuardError("a trigger fires for replicated changes"), KeyError("bug")],
                         ids=type)
def test_a_trigger_guard_or_a_bug_is_raised(exc: BaseException) -> None:
    with pytest.raises(type(exc)):
        _replication(exc)._catalog_error(Batch(shard_id="s", entries=()))
