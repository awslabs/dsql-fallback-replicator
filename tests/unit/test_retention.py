# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Time to data loss lower bounds (design §3.12, requirements 3-7, 8-12-1)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.source.retention import (
    CLOCK_MARGIN,
    CheckpointOutOfRetention,
    ShardProgress,
    check,
    lower_bound,
    stream_floor,
    stream_headroom,
)

from .runnable_checks import problems

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)
WEEK = timedelta(hours=168)


def test_consumed_shard_uses_the_later_of_last_arrival_and_caught_up() -> None:
    shard = ShardProgress("s0", sequence_number="9", last_arrival_at=T0, caught_up_at=T0 + timedelta(hours=2))
    assert lower_bound(shard, {}, T0 - timedelta(days=1)) == T0 + timedelta(hours=2)
    shard = ShardProgress("s0", sequence_number="9", last_arrival_at=T0 + timedelta(hours=3), caught_up_at=T0)
    assert lower_bound(shard, {}, T0 - timedelta(days=1)) == T0 + timedelta(hours=3)


def test_unconsumed_root_shard_uses_the_stream_floor() -> None:
    # From where such a shard starts reading: START_MARGIN before cutover_at (tests/unit/test_start_margin.py).
    floor = stream_floor(T0, T0 + timedelta(hours=1))
    assert floor == T0 + timedelta(minutes=55)
    assert stream_floor(T0, None) == T0
    assert stream_floor(T0, T0 + timedelta(minutes=2)) == T0          # never before the stream was created
    assert lower_bound(ShardProgress("s0"), {}, floor) == floor


def test_unconsumed_child_uses_the_parents_last_arrival_and_caught_up() -> None:
    """caught_up_at comes only from responses of a shard that was still open (PollResult.at_tip),
    so it is before the split and every child record arrived after it."""
    parent = ShardProgress("p", sequence_number="5", last_arrival_at=T0 + timedelta(hours=1),
                           caught_up_at=T0 + timedelta(hours=9), closed=True)
    child = ShardProgress("c", parent_shard_ids=("p",))
    assert lower_bound(child, {"p": parent, "c": child}, T0) == T0 + timedelta(hours=9)


def test_a_child_of_a_long_idle_parent_is_not_out_of_retention() -> None:
    """The parent's last record arrived 8 days ago (retention 7 days), but run read it to its tip
    every minute until the split: the child's records are recent."""
    now = T0 + timedelta(days=8)
    parent = ShardProgress("p", sequence_number="5", last_arrival_at=T0, caught_up_at=now - timedelta(minutes=2),
                           closed=True)
    child = ShardProgress("c", parent_shard_ids=("p",))
    check("c", lower_bound(child, {"p": parent, "c": child}, T0), WEEK, now, never_consumed=True)


def test_the_response_that_closes_a_shard_is_not_a_tip() -> None:
    from dsql_fallback_replicator.source.shard_reader import PollResult

    assert PollResult((), T0, 0).at_tip
    assert not PollResult((), T0, 0, shard_closed=True).at_tip


def test_stream_headroom_skips_closed_shards_and_sorts() -> None:
    now = T0 + timedelta(days=3)
    shards = [
        ShardProgress("old", sequence_number="1", last_arrival_at=T0),
        ShardProgress("fresh", sequence_number="2", last_arrival_at=now),
        ShardProgress("done", sequence_number="3", last_arrival_at=T0 - timedelta(days=30), closed=True),
    ]
    result = stream_headroom(shards, T0 - timedelta(days=1), WEEK, now)
    assert [h.shard_id for h in result] == ["old", "fresh"]
    assert result[0].remaining == WEEK - timedelta(days=3) - CLOCK_MARGIN


def test_check_raises_once_the_bound_may_have_expired() -> None:
    check("s0", T0, WEEK, T0 + WEEK - 2 * CLOCK_MARGIN)
    with pytest.raises(CheckpointOutOfRetention) as caught:
        check("s0", T0, WEEK, T0 + WEEK)
    assert caught.value.shard_id == "s0" and "dfr " not in (caught.value.action or "")
    assert [c.text for c in caught.value.commands] == ["dfr admin checkpoint reset --shard s0 --to oldest",
                                                       "dfr start", "dfr admin resync --all"]
    assert problems(caught.value.commands, tolerate=()) == []


# --------------------------------------------------------------------------- retention increases


def test_raising_retention_does_not_revive_records_that_already_expired() -> None:
    """24 h retention, target down for 30 h, then raised to 48 h: the oldest 6 h are gone."""
    from dsql_fallback_replicator.source.retention import Retention, check

    day, outage = timedelta(hours=24), timedelta(hours=30)
    bound = T0
    raised_at = T0 + outage
    kept = Retention(day).observe(timedelta(hours=48), raised_at)
    assert kept.period == timedelta(hours=48) and len(kept.increases) == 1
    assert kept.expires_at(bound) == bound + day                 # expired before the increase
    with pytest.raises(CheckpointOutOfRetention):
        check("s", bound, kept, raised_at + timedelta(minutes=1))
    # A record that was still inside 24 h when the period grew gets the 48 h.
    fresh = raised_at - timedelta(hours=1)
    assert kept.expires_at(fresh) == fresh + timedelta(hours=48)
    # Without the history the same check would pass (the defect this guards against).
    check("s", bound, timedelta(hours=48), raised_at + timedelta(minutes=1))


def test_retention_history_survives_the_status_document_and_decreases_apply_at_once() -> None:
    from dsql_fallback_replicator.source.retention import Retention

    kept = (Retention(timedelta(hours=24)).observe(timedelta(hours=72), T0)
            .observe(timedelta(hours=48), T0 + timedelta(hours=1))
            .observe(timedelta(hours=96), T0 + timedelta(hours=2)))
    assert kept.period == timedelta(hours=96) and [c.before for c in kept.increases] == [
        timedelta(hours=24), timedelta(hours=48)]
    again = Retention.from_cache(kept.period, kept.as_cache())
    assert again == kept
    assert Retention.from_cache(timedelta(hours=1), [{"at": "nonsense"}, None]).increases == ()
