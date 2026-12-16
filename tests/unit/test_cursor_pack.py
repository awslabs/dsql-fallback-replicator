# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Snapshot cursors: target key values survive ``pack`` and ``unpack`` (requirement 12-3; design §12)."""

from __future__ import annotations

import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from dsql_fallback_replicator.record.decode import END_OF_DAY, INFINITY, NEG_INFINITY
from dsql_fallback_replicator.target.rows import pack, unpack


def test_every_key_kind_round_trips() -> None:
    values = [True, 2**70, Decimal("-1.50"), "한글", b"\x00\xff", uuid.UUID(int=7),
              datetime(2026, 11, 12, 1, 2, 3, 456789, tzinfo=timezone.utc), datetime(2026, 11, 12, 1, 2, 3),
              date(2026, 11, 12), time(23, 59, 59, 1), timedelta(days=-1, microseconds=3),
              INFINITY, NEG_INFINITY, END_OF_DAY]
    back = unpack(pack(values))
    assert back == values
    assert [type(v) for v in back or []] == [type(v) for v in values]
    assert back is not None and back[-3] is INFINITY and back[-2] is NEG_INFINITY and back[-1] is END_OF_DAY


def test_none_stays_none() -> None:
    assert pack(None) is None
    assert unpack(None) is None


def test_an_unknown_kind_is_refused() -> None:
    # Pins today's behaviour (a KeyError naming the kind), not a contract: the cursor is only
    # ever written by pack, so only a damaged snapshot_progress row reaches this.
    with pytest.raises(KeyError, match="float"):
        unpack('[["float", "1.5"]]')
