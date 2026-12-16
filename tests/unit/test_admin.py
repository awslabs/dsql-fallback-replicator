# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pure parts of the admin commands and ``run --dry-run`` (task 13; its arguments are in test_dry_run.py)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.shadow_cmd import mask
from dsql_fallback_replicator.meta.checkpoint import start_position
from dsql_fallback_replicator.source.kinesis import IteratorPosition
from dsql_fallback_replicator.source.retention import ShardProgress, lower_bound

NOW = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
FLOOR = NOW - timedelta(days=30)


def test_reset_positions() -> None:
    default = IteratorPosition.at_timestamp(FLOOR)
    assert start_position(ShardProgress("s"), default) == default
    assert start_position(ShardProgress("s", reset_position="trim-horizon", reset_at=NOW), default) == \
        IteratorPosition.trim_horizon()
    assert start_position(ShardProgress("s", reset_position="at-timestamp", reset_at=NOW), default) == \
        IteratorPosition.at_timestamp(NOW)


def test_a_reset_moves_the_retention_bound() -> None:
    plain = ShardProgress("s")
    assert lower_bound(plain, {"s": plain}, FLOOR) == FLOOR
    reset = ShardProgress("s", reset_position="trim-horizon", reset_at=NOW - timedelta(hours=1))
    assert lower_bound(reset, {"s": reset}, FLOOR) == NOW - timedelta(hours=1)
    older = ShardProgress("s", reset_position="at-timestamp", reset_at=FLOOR - timedelta(days=1))
    assert lower_bound(older, {"s": older}, FLOOR) == FLOOR          # never before the floor
    consumed = ShardProgress("s", sequence_number="9", last_arrival_at=NOW, reset_at=FLOOR)
    assert lower_bound(consumed, {"s": consumed}, FLOOR) == NOW      # a sequence number wins


def test_shadow_samples_hide_values() -> None:
    assert mask("column qty: int4 value 'abc' has JSON type str") == "column qty: int4 value '…' has JSON type str"
    assert mask('value "secret" too long') == "value '…' too long"
    assert mask("out of range: 1234567 for int2") == "out of range: # for int2"
    assert mask("varchar(100)") == "varchar(100)"


def test_admin_arguments() -> None:
    args = parse_args(["c.yaml", "admin", "checkpoint", "reset", "--all", "--to", "oldest", "--yes",
                       "--accept-stream-replaced"])
    assert (args.all_shards, args.to, args.yes, args.accept_stream_replaced) == (True, "oldest", True, True)
    args = parse_args(["c.yaml", "admin", "checkpoint", "reset", "--shard", "a", "--shard", "b",
                       "--to", "2026-11-01T00:00:00Z"])
    assert args.shards == ["a", "b"] and args.to == "2026-11-01T00:00:00Z"
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "admin", "checkpoint", "reset", "--all", "--to", "latest"])
    args = parse_args(["c.yaml", "admin", "checkpoint", "replay", "--table", "app.t", "--pk", "1", "--pk", "x",
                       "--since", "2026-11-01T00:00:00Z"])
    assert args.pk == ["1", "x"]
    assert parse_args(["c.yaml", "admin", "dlq", "replay", "--id", "3", "--id", "4"]).ids == [3, 4]
    args = parse_args(["c.yaml", "admin", "dlq", "purge", "--replayed", "--yes"])
    assert args.replayed and args.yes and not args.every
    assert parse_args(["c.yaml", "tables", "--table", "app.t", "--json"]).tables == "app.t"
