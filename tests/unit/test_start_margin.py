# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The start margin (2026-12-09 CLI benchmark, rank 4): a shard with no checkpoint starts reading
``START_MARGIN`` (5 minutes) before ``baseline.cutover_at``, through one helper
(``retention.first_read_at``) that run's readers, run --dry-run's readers and the stream floor (so
the start judgement's ``start_before``) all use. The stored cutover_at stays as it is, a reset
position (``admin checkpoint reset --to``) is taken as given, and the screens that say where run
reads from say ``5m before cutover_at <time>``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.apply import replication
from dsql_fallback_replicator.apply.replication import Replication
from dsql_fallback_replicator.cli import shadow_cmd
from dsql_fallback_replicator.cli.check_cmd import margin_facts
from dsql_fallback_replicator.cli.output import format_duration
from dsql_fallback_replicator.cli.report import Fact
from dsql_fallback_replicator.cli.start_cmd import _reads_from
from dsql_fallback_replicator.meta import checkpoint
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.source.kinesis import IteratorPosition
from dsql_fallback_replicator.source.retention import (CLOCK_MARGIN, MARGIN_TEXT, START_MARGIN, ShardProgress,
                                                       first_read_at, initial_position, lower_bound, stream_floor,
                                                       with_margin)
from dsql_fallback_replicator.startup import first_reads_from

from .test_startup_plan import CUTOVER, config, plan, stored

AT = datetime(2026, 12, 3, 4, 59, tzinfo=timezone.utc)


# --------------------------------------------------------------------------- the helper


def test_the_margin_is_five_minutes_and_its_text_is_what_format_duration_writes() -> None:
    assert START_MARGIN == timedelta(minutes=5)
    assert format_duration(START_MARGIN.total_seconds()) == MARGIN_TEXT == "5m"


def test_a_shard_with_no_checkpoint_starts_the_margin_before_cutover_at() -> None:
    assert first_read_at(AT) == AT - timedelta(minutes=5)
    assert initial_position("at-timestamp", AT) == IteratorPosition.at_timestamp(AT - START_MARGIN)


@pytest.mark.parametrize("start, cutover_at", [("trim-horizon", AT), ("trim-horizon", None), ("at-timestamp", None)])
def test_without_a_cut_over_time_to_start_from_it_reads_the_trim_horizon(start: str,
                                                                         cutover_at: Optional[datetime]) -> None:
    assert initial_position(start, cutover_at) == IteratorPosition.trim_horizon()


def test_the_stored_cutover_at_stays_as_it_is() -> None:
    cfg = config()
    initial_position(cfg.baseline.start, cfg.baseline.cutover_at)
    stream_floor(CUTOVER - timedelta(days=30), cfg.baseline.cutover_at)
    assert cfg.baseline.cutover_at == CUTOVER


def test_the_records_of_the_margin_are_read() -> None:
    """A host clock 3 minutes fast (cutover_at 3 minutes after the application's first write):
    the first write is read; one from before the margin is not (the clone holds it)."""
    stream = FakeKinesis(1, created_at=AT - timedelta(days=30), now=lambda: AT + timedelta(minutes=10))
    [shard] = stream.shard_ids
    stream.put(b"before the margin", shard, arrival=AT - timedelta(minutes=6))
    stream.put(b"first write", shard, arrival=AT - timedelta(minutes=3))
    stream.put(b"after", shard, arrival=AT + timedelta(minutes=1))
    iterator = stream.get_shard_iterator(shard, initial_position("at-timestamp", AT))
    assert [r.data for r in stream.get_records(iterator, 100).records] == [b"first write", b"after"]


# --------------------------------------------------------------------------- the floor and start_before


def test_the_floor_is_where_a_shard_with_no_checkpoint_starts() -> None:
    created = AT - timedelta(days=30)
    assert stream_floor(created, AT) == AT - START_MARGIN
    assert stream_floor(created, None) == created
    # a cut over time within the margin after the stream was created: the stream's creation
    assert stream_floor(AT - timedelta(minutes=2), AT) == AT - timedelta(minutes=2)


def test_a_reset_position_is_taken_as_given() -> None:
    """``admin checkpoint reset --to <time>``: the shard starts at that time, not the margin before."""
    reset = ShardProgress("s", reset_position=checkpoint.AT_TIMESTAMP, reset_at=AT)
    default = initial_position("at-timestamp", AT - timedelta(days=1))
    assert checkpoint.start_position(reset, default) == IteratorPosition.at_timestamp(AT)
    assert checkpoint.start_position(ShardProgress("s"), default) == default
    # its loss counts from the reset time on, as before
    assert lower_bound(reset, {"s": reset}, stream_floor(AT - timedelta(days=30), AT - timedelta(days=1))) == AT


def test_start_before_counts_from_the_margin(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    result = plan(monkeypatch, cfg, stored(cfg))
    assert result.start_before == CUTOVER - START_MARGIN + timedelta(hours=168) - CLOCK_MARGIN
    [shard] = result.shards
    assert shard.never_read and shard.bound == CUTOVER - START_MARGIN


# --------------------------------------------------------------------------- run and run --dry-run


class _Started(Exception):
    pass


def test_run_starts_a_shard_with_no_checkpoint_the_margin_before() -> None:
    """``Replication._start_threads``: the readers' default position is the helper's."""
    cfg = config()
    run = object.__new__(Replication)
    contexts: list[Any] = []

    def capture(ctx: Any) -> Any:
        contexts.append(ctx)
        raise _Started

    run.cfg = cfg
    run.pool = SimpleNamespace(last_wait_seconds=0.0)  # type: ignore[assignment]
    run.scheduler = run.retention = run.applier = run.jobs = object()  # type: ignore[assignment]
    run.kinesis = run.reassembler = run.stats = run.watch = run.log = object()  # type: ignore[assignment]
    run.floor = stream_floor(CUTOVER - timedelta(days=30), cfg.baseline.cutover_at)
    run._new_shard_workers = capture  # type: ignore[method-assign]
    with pytest.raises(_Started):
        run._start_threads(1)
    [ctx] = contexts
    assert ctx.initial == IteratorPosition.at_timestamp(CUTOVER - START_MARGIN)
    assert ctx.floor == CUTOVER - START_MARGIN
    assert replication.initial_position is initial_position


class _Db:
    def rollback(self) -> None:
        pass


class _Kinesis:
    def __init__(self, *shards: str) -> None:
        self.shards = shards

    def list_shards(self) -> list[Any]:
        return [SimpleNamespace(shard_id=s) for s in self.shards]


def _dry_run_positions(monkeypatch: pytest.MonkeyPatch, cfg: Any,
                       progress: dict[str, ShardProgress]) -> dict[str, IteratorPosition]:
    positions: dict[str, IteratorPosition] = {}

    def read(client: Any, shard_id: str, position: IteratorPosition, **kwargs: Any) -> Any:
        positions[shard_id] = position
        return iter(())

    monkeypatch.setattr(shadow_cmd.checkpoint, "load_progress", lambda db: progress)
    monkeypatch.setattr(shadow_cmd.scan, "read", read)
    services = SimpleNamespace(kinesis=lambda c: _Kinesis("new", "reset", "read"))
    shadow_cmd._read(cfg, services, _Db(), None, shadow_cmd.Shadow(), shadow_cmd.Reading(),  # type: ignore[arg-type]
                     should_stop=lambda: False, records=10, sleep=lambda s: None)
    return positions


def test_the_dry_run_reads_from_where_run_would(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config()
    progress = {"reset": ShardProgress("reset", reset_position=checkpoint.AT_TIMESTAMP, reset_at=AT),
                "read": ShardProgress("read", sequence_number="49")}
    positions = _dry_run_positions(monkeypatch, cfg, progress)
    assert positions == {"new": IteratorPosition.at_timestamp(CUTOVER - START_MARGIN),
                         "reset": IteratorPosition.at_timestamp(AT),
                         "read": IteratorPosition.after("49")}


def test_the_dry_run_of_a_trim_horizon_baseline_reads_the_trim_horizon(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = config(baseline={"start": "trim-horizon", "cutover_at": None})
    positions = _dry_run_positions(monkeypatch, cfg, {})
    assert set(positions.values()) == {IteratorPosition.trim_horizon()}


# --------------------------------------------------------------------------- the screens


def test_where_run_reads_from_says_the_margin() -> None:
    assert with_margin("cutover_at 2026-12-03 04:59 UTC (baseline.start: at-timestamp)") == \
        "5m before cutover_at 2026-12-03 04:59 UTC (baseline.start: at-timestamp)"
    once = with_margin("cutover_at 2026-12-03 04:59 UTC")
    assert with_margin(once) == once == "5m before cutover_at 2026-12-03 04:59 UTC"
    for other in ("the checkpoints", "the trim horizon (baseline.start: trim-horizon)",
                  "2026-12-03 04:59 UTC (admin checkpoint reset)"):
        assert with_margin(other) == other


def test_check_and_start_say_the_margin() -> None:
    facts = [Fact("config", "c.yaml"), Fact("reads from", "cutover_at 2026-12-03 04:59 UTC (baseline.start: x)")]
    assert margin_facts(facts) == [Fact("config", "c.yaml"),
                                   Fact("reads from", "5m before cutover_at 2026-12-03 04:59 UTC (baseline.start: x)")]
    cfg = SimpleNamespace(baseline=SimpleNamespace(cutover_at=AT))
    # Without a fact (start's preview: "run starts and reads from <where>", re-test Q-51).
    assert _reads_from(None, cfg, started=False) == "5m before cutover_at 2026-12-03 04:59 UTC"
    assert _reads_from(None, cfg, started=True) == "its checkpoints"
    # The children's fact first (B7-R1): the plan's words, without their baseline.start part.
    assert _reads_from("the checkpoints", cfg, started=True) == "its checkpoints"
    assert _reads_from("cutover_at 2026-12-03 04:59 UTC (baseline.start: at-timestamp)", cfg, started=False) == \
        "5m before cutover_at 2026-12-03 04:59 UTC"
    assert _reads_from("the trim horizon (baseline.start: trim-horizon)", cfg, started=False) == "the trim horizon"


# --------------------------------------------------------------------------- before _dfr_meta (re-test Q-42)

TRIM_HORIZON = {"mode": "snapshot", "start": "trim-horizon", "cutover_at": None}


@pytest.mark.parametrize("baseline", [None, TRIM_HORIZON])
def test_where_a_fresh_run_reads_is_the_plan_s_own_words(monkeypatch: pytest.MonkeyPatch,
                                                         baseline: Optional[dict[str, Any]]) -> None:
    """``startup.first_reads_from``, init's check phase's fact before _dfr_meta exists, says what
    run's start judgement says for a target that never replicated."""
    cfg = config(baseline=baseline) if baseline else config()
    assert plan(monkeypatch, cfg, stored(cfg)).reads_from == first_reads_from(cfg)


def test_a_fresh_run_of_a_trim_horizon_baseline_reads_the_trim_horizon() -> None:
    """The fact's words for a snapshot baseline that starts at the trim horizon. dfr start's preview
    does not read it yet: it reads its run --check child, whose plan stops at the state store before
    init (B8, Q-51)."""
    assert first_reads_from(config(baseline=TRIM_HORIZON)) == "the trim horizon (baseline.start: trim-horizon)"


def test_a_declared_baseline_without_a_cut_over_time_has_no_place_to_say() -> None:
    """run refuses it (declared_trim_horizon): no fact names a place run will not read from (D4)."""
    assert first_reads_from(config(baseline={"start": "trim-horizon", "cutover_at": None})) is None
