# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.meta.stream_identity import (
    StreamIdentity,
    differences,
    mismatch_error,
    require_identity_for_run,
)

CREATED = datetime(2026, 10, 1, 9, 0, 0, 123000, tzinfo=timezone.utc)
STORED = StreamIdentity(
    dsql_cluster_id="exampleclusterid0123456789",
    cdc_stream_id="abcd2345efgh6789ijkl0mnopq",
    kinesis_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc",
    kinesis_created_at=CREATED,
    target_engine="aurora-postgresql",
)


def test_identical_identity_matches() -> None:
    assert differences(STORED, STORED) == []
    assert mismatch_error(STORED, STORED) is None


def test_creation_time_is_compared_at_millisecond_precision() -> None:
    # MySQL DATETIME(6) and Kinesis timestamps may differ below a millisecond.
    nearly = replace(STORED, kinesis_created_at=CREATED + timedelta(microseconds=400))
    assert differences(STORED, nearly) == []


def test_naive_utc_from_mysql_equals_aware_value() -> None:
    naive = replace(STORED, kinesis_created_at=CREATED.replace(tzinfo=None))
    assert differences(naive, STORED) == []


@pytest.mark.parametrize(
    ("change", "fragment"),
    [
        ({"kinesis_created_at": CREATED + timedelta(days=1)}, "was re-created"),
        ({"kinesis_arn": STORED.kinesis_arn.replace("dfr-cdc", "dfr-cdc-2")}, "Kinesis stream: recorded"),
        ({"cdc_stream_id": "newstream0000000000000000a"},
         "CDC stream: recorded abcd2345efgh6789ijkl0mnopq, configured newstream0000000000000000a"),
    ],
)
def test_stream_replacement_points_to_rebaseline(change: dict, fragment: str) -> None:
    err = mismatch_error(STORED, replace(STORED, **change))
    assert err is not None
    assert err.what == "the CDC or Kinesis stream was replaced since init"
    assert fragment in (err.why or "")
    assert [c.text for c in err.commands] == [
        "dfr admin checkpoint reset --all --to oldest --accept-stream-replaced", "dfr start",
        "dfr admin resync --all"]
    assert "(runbook, CDC stream FAILED)" in (err.action or "") and "dfr " not in (err.action or "")


@pytest.mark.parametrize("change", [{"dsql_cluster_id": "othercluster"}, {"target_engine": "aurora-mysql"}])
def test_different_setup_points_to_reset(change: dict) -> None:
    err = mismatch_error(STORED, replace(STORED, **change))
    assert err is not None
    assert err.what == "this _dfr_meta belongs to a different replication setup"
    assert [c.text for c in err.commands] == ["dfr admin state reset",
                                              "dfr init --confirm-migration-complete"]


def test_run_requires_a_recorded_identity() -> None:
    with pytest.raises(ReplicatorError) as caught:
        require_identity_for_run(None, STORED)
    assert [c.text for c in caught.value.commands] == ["dfr init", "dfr start"]
    require_identity_for_run(STORED, STORED)  # no error
