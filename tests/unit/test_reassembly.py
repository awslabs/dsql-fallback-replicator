# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Fragment joining, CRC32C, the synthetic full record, and stream time (task 7.1)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.apply.applier import Applier
from dsql_fallback_replicator.apply.encoding import EncodePolicy
from dsql_fallback_replicator.apply.reassemble import Reassembler
from dsql_fallback_replicator.config.model import EvidenceConfig, PolicyConfig
from dsql_fallback_replicator.meta.checkpoint import stream_position
from dsql_fallback_replicator.record.envelope import ChangeRecord, parse_record
from dsql_fallback_replicator.record.reassembly import ReassemblyError, checksum, join, synthesize
from dsql_fallback_replicator.source.retention import ShardProgress

from .cdc_records import chunked

T0 = datetime(2026, 11, 1, tzinfo=timezone.utc)


def test_crc32c_check_value() -> None:
    # The CRC-32C (Castagnoli) check value from RFC 3720 / the standard catalogue.
    assert checksum("123456789") == 0xE3069283


def test_crc32c_is_over_utf8_text() -> None:
    assert checksum("한글") == checksum(join(["한", "글"]))
    assert checksum("한글") != checksum("한")


def test_synthesize_splices_the_image_text_exactly() -> None:
    image = '{"id": 7, "qty": 9007199254740993, "price": "1.10", "ratio": 1.10, "note": "a\\u00e9b"}'
    main = chunked("app.orders", 1_705_318_200_000_000_123, "c1", 3, checksum(image), tx="t9").decode()
    data = synthesize(main, {"after": image})
    assert image in data.decode()          # the digits DSQL wrote are kept as written
    record = parse_record(data)
    assert isinstance(record, ChangeRecord) and record.type == "full" and record.is_complete
    assert record.after is not None and record.after["qty"] == 9007199254740993
    assert str(record.after["ratio"]) == "1.10"
    assert record.ts_ns == 1_705_318_200_000_000_123
    assert record.transaction is not None and record.transaction.record_id == "t9-c1"
    assert "chunked" not in json.loads(data)


def test_synthesize_with_both_images() -> None:
    document = json.loads(chunked("app.orders", 5, "a1", 1, 0))
    document["op"] = "u"
    document["chunked"]["before"] = {"chunk_id": "b1", "total_fragments": 1, "crc32c": "0"}
    data = synthesize(json.dumps(document), {"before": '{"id": 1}', "after": '{"id": 1, "qty": 2}'})
    parsed = json.loads(data)
    assert parsed["before"] == {"id": 1} and parsed["after"] == {"id": 1, "qty": 2}


@pytest.mark.parametrize("images", [{}, {"before": "{}"}, {"after": "{}", "before": "{}"}, {"other": "{}"}])
def test_images_must_match_the_chunked_references(images: dict) -> None:
    with pytest.raises(ReassemblyError):
        synthesize(chunked("app.orders", 5, "c1", 1, 0).decode(), images)


def test_only_chunked_records_are_synthesized() -> None:
    with pytest.raises(ReassemblyError):
        synthesize('{"type": "full", "op": "c"}', {"after": "{}"})
    with pytest.raises(ReassemblyError):
        synthesize("{not json", {"after": "{}"})


def progress(shard: str, arrival: datetime | None = None, caught_up: datetime | None = None,
             closed: bool = False) -> ShardProgress:
    return ShardProgress(shard, (), "1" if arrival else None, arrival, caught_up, closed)


def test_stream_position_is_the_slowest_open_shard() -> None:
    shards = [
        progress("a", T0 + timedelta(minutes=5)),
        progress("b", T0 + timedelta(minutes=1), caught_up=T0 + timedelta(minutes=9)),   # idle, at the tip
        progress("c", T0 + timedelta(minutes=3)),
        progress("d", T0, closed=True),                                                 # finished parent
    ]
    assert stream_position(shards) == T0 + timedelta(minutes=3)


def test_stream_position_waits_for_an_unread_shard() -> None:
    assert stream_position([progress("a", T0), progress("child")]) is None
    assert stream_position([]) is None


def test_fragment_timeout_must_exceed_the_warning() -> None:
    with pytest.raises(ValueError):
        PolicyConfig(fragment_warn_seconds=900, fragment_timeout_seconds=900)
    assert PolicyConfig().fragment_timeout_seconds == 86_400 and PolicyConfig().fragment_warn_seconds == 600
    assert EvidenceConfig().ledger_open_timeout_seconds == 600


def test_only_the_lease_holders_applier_reassembles() -> None:
    """Expiry cleanup checks the lease of the Applier's owner. An Applier without one (side
    writers, admin tables) is refused when the Reassembler is built, not in the periodic job."""
    pool = object()
    with pytest.raises(ValueError, match="holds the lease"):
        Reassembler(pool, Applier(pool, None, dict), dict, EncodePolicy())  # type: ignore[arg-type]
    built = Reassembler(pool, Applier(pool, "i-0abc:4123:1", dict), dict, EncodePolicy())  # type: ignore[arg-type]
    assert built.applier.owner_id == "i-0abc:4123:1"
