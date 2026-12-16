# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import inspect
import re
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.meta import lease
from dsql_fallback_replicator.meta.lease import Decision, LeaseState, decide

ME = ProcessIdentity(instance_id="i-0aaaaaaaaaaaaaaaa", pid=4123, started_at=1_800_000_000)
OTHER_HOST = ProcessIdentity(instance_id="i-0bbbbbbbbbbbbbbbb", pid=777, started_at=1_799_999_000)
SAME_HOST_OTHER_PROCESS = ProcessIdentity(instance_id=ME.instance_id, pid=999, started_at=1_799_999_000)

FREE = LeaseState(
    owner_id=None, instance_id=None, acquired_at=None, heartbeat_at=None, seconds_since_heartbeat=None,
    ttl_seconds=60, heartbeat_seq=0, frozen_at=None, frozen_by=None, frozen_reason=None,
)


def held_by(owner: ProcessIdentity, age: float = 5.0) -> LeaseState:
    return replace(
        FREE,
        owner_id=owner.owner_id,
        instance_id=owner.instance_id,
        heartbeat_at=datetime(2026, 11, 1, tzinfo=timezone.utc),
        seconds_since_heartbeat=age,
    )


def alive(pid: int) -> bool:
    return True


def dead(pid: int) -> bool:
    return False


@pytest.mark.parametrize(
    ("state", "is_alive", "expected"),
    [
        (FREE, alive, Decision.TAKE_FREE),
        (held_by(ME), alive, Decision.TAKE_OWN),
        (held_by(OTHER_HOST, age=5), alive, Decision.REFUSE_HELD),
        (held_by(OTHER_HOST, age=60), alive, Decision.REFUSE_HELD),  # exactly at TTL is still held
        (held_by(OTHER_HOST, age=61), alive, Decision.TAKE_EXPIRED),
        (held_by(SAME_HOST_OTHER_PROCESS), dead, Decision.TAKE_CRASHED_SAME_HOST),
        # A second `run` started by mistake on the same host must not steal the lease (3-12).
        (held_by(SAME_HOST_OTHER_PROCESS), alive, Decision.REFUSE_HELD),
        # The old owner's PID was reused by this very process: the old owner is gone.
        (held_by(replace(ME, started_at=1_700_000_000)), alive, Decision.TAKE_CRASHED_SAME_HOST),
        # PID liveness only means something on the owner's own host.
        (held_by(OTHER_HOST), dead, Decision.REFUSE_HELD),
        (replace(held_by(OTHER_HOST), frozen_at=datetime(2026, 11, 1, tzinfo=timezone.utc)), alive, Decision.REFUSE_FROZEN),
        (replace(FREE, frozen_at=datetime(2026, 11, 1, tzinfo=timezone.utc)), alive, Decision.REFUSE_FROZEN),
    ],
)
def test_decide(state: LeaseState, is_alive, expected: Decision) -> None:
    assert decide(state, ME, is_alive) is expected


def test_owner_without_heartbeat_is_not_held() -> None:
    state = replace(FREE, owner_id=OTHER_HOST.owner_id, seconds_since_heartbeat=None)
    assert decide(state, ME, alive) is Decision.TAKE_EXPIRED


def test_hostname_fallback_owner_ids_parse() -> None:
    me = ProcessIdentity(instance_id="host:dev-mac:local", pid=10, started_at=1)
    other = ProcessIdentity(instance_id="host:dev-mac:local", pid=11, started_at=1)
    assert decide(held_by(other), me, dead) is Decision.TAKE_CRASHED_SAME_HOST


def test_frozen_error_exits_with_frozen_code() -> None:
    state = replace(FREE, frozen_at=datetime(2026, 11, 1, tzinfo=timezone.utc), frozen_by="ops", frozen_reason="rollback")
    err = lease.frozen_error(state)
    assert err.exit_code == ExitCode.FROZEN
    assert "frozen at 2026-11-01" in (err.why or "") and "rollback" in (err.why or "")


def test_lease_logic_uses_only_the_database_clock() -> None:
    """Requirement 7-12: no local clock in lease decisions or SQL."""
    source = inspect.getsource(lease)
    assert not re.search(r"\b(time\.time|datetime\.now|datetime\.utcnow|monotonic)\b", source)
