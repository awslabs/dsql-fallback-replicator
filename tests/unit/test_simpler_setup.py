# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The shorter preparation (D109): the CDC stream found by its Kinesis stream, whole schemas to
replicate and the canary schema made by init as admin. The configuration from a few questions is
in test_configure.py, the bundle's install script in test_install_script.py and the clone's own
secret in test_setup_scripts.py.
"""

from __future__ import annotations

from typing import Any

import pytest

from dsql_fallback_replicator.config.model import MappingConfig, ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.mapping.model import Classification
from dsql_fallback_replicator.source.aws import CdcStreamInfo, find_cdc_stream
from dsql_fallback_replicator.supervisor import canary

from .catalog_builders import col, snapshot, table

KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
CLUSTER = "exampleclusterid0123456789"


# --------------------------------------------------------------------------- the CDC stream


class Streams:
    def __init__(self, *streams: CdcStreamInfo) -> None:
        self.streams = list(streams)

    def kinesis_stream(self, arn: str) -> Any:
        raise AssertionError("not used")

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo:
        raise AssertionError("not used")

    def cdc_streams(self, cluster_id: str) -> list[CdcStreamInfo]:
        return self.streams


def stream(stream_id: str, status: str = "ACTIVE", into: str = KINESIS) -> CdcStreamInfo:
    return CdcStreamInfo(CLUSTER, stream_id, status, kinesis_arn=into)


def test_the_cdc_stream_is_the_one_that_delivers_to_the_kinesis_stream() -> None:
    other = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/analytics"
    assert find_cdc_stream(Streams(stream("a", into=other), stream("b")), CLUSTER, KINESIS).stream_id == "b"
    # A FAILED stream next to its replacement: the replacement (runbook, CDC stream FAILED).
    assert find_cdc_stream(Streams(stream("old", "FAILED"), stream("new")), CLUSTER, KINESIS).stream_id == "new"
    # Deleted ones do not count.
    assert find_cdc_stream(Streams(stream("gone", "DELETED"), stream("b")), CLUSTER, KINESIS).stream_id == "b"


def test_no_or_several_matching_streams_say_what_to_do() -> None:
    with pytest.raises(ReplicatorError) as none:
        find_cdc_stream(Streams(stream("a", into="arn:aws:kinesis:ap-northeast-2:111122223333:stream/x")),
                        CLUSTER, KINESIS)
    # The stream by its short name; the stream script run, not only fetched (E3, E20).
    assert none.value.what == f"no CDC stream of cluster {CLUSTER} delivers to Kinesis stream dfr-cdc"
    assert KINESIS.endswith("/dfr-cdc")
    assert "stream/x" in (none.value.why or "") and "stream script" in (none.value.action or "")
    assert [(c.text, c.where) for c in none.value.commands] == [("cd ~/dfr-setup && ./dfr-run stream",
                                                                "admin shell")]
    with pytest.raises(ReplicatorError) as several:
        find_cdc_stream(Streams(stream("a"), stream("b")), CLUSTER, KINESIS)
    assert "a (ACTIVE), b (ACTIVE)" == several.value.why and "source.cdc_stream_id" in (several.value.action or "")


def test_with_cdc_stream_sets_only_the_id(minimal_config: ReplicatorConfig) -> None:
    found = minimal_config.with_cdc_stream("str-found")
    assert found.source.cdc_stream_id == "str-found" and found.target == minimal_config.target


@pytest.fixture
def minimal_config() -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": CLUSTER, "kinesis_stream_arn": KINESIS},
        "target": {"engine": "aurora-mysql", "host": "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:m-AbC"}}})


# --------------------------------------------------------------------------- schemas


def test_include_schemas_leaves_out_every_other_schema() -> None:
    """The guide asked for patterns (ecommerce.*) in exclude_tables; a schema list covers it."""
    tables = [table(key, [col("id", "int4", nullable=False)], ("id",)) for key in ("ecommerce.orders", "scratch.tmp")]
    targets = [table(key, [col("id", "int4", nullable=False)], ("id",)) for key in ("ecommerce.orders", "scratch.tmp")]
    dsql = snapshot("dsql", "aurora-dsql", *tables)
    target = snapshot("target", "aurora-postgresql", *targets)
    mappings = derive_mappings(dsql, target, MappingConfig(include_schemas=["ecommerce"]), "aurora-postgresql")
    assert mappings.tables["scratch.tmp"].classification is Classification.EXCLUDED
    assert mappings.tables["ecommerce.orders"].replicable
    everything = derive_mappings(dsql, target, MappingConfig(), "aurora-postgresql")
    assert all(m.replicable for m in everything.tables.values())


# --------------------------------------------------------------------------- the canary schema


class Recorder:
    def __init__(self, schema_exists: bool) -> None:
        self.schema_exists = schema_exists
        self.statements: list[str] = []

    def fetchone(self, sql: str, params: Any = None) -> Any:
        if "information_schema.schemata" in sql:
            return (1,) if self.schema_exists else None
        return None

    def execute(self, sql: str, params: Any = None) -> int:
        self.statements.append(sql)
        return 1

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass


def test_init_creates_the_canary_schema_when_it_is_missing() -> None:
    """With the DSQL admin role (the default setup) nothing is to run on DSQL first: `setup sql`
    printed CREATE SCHEMA dfr for the operator to run as admin."""
    missing = Recorder(schema_exists=False)
    assert canary.ensure_table(missing, "dfr")  # type: ignore[arg-type]
    assert missing.statements[0] == 'CREATE SCHEMA "dfr"' and "CREATE TABLE" in missing.statements[1]
    present = Recorder(schema_exists=True)
    canary.ensure_table(present, "dfr")  # type: ignore[arg-type]
    assert not any(s.startswith("CREATE SCHEMA") for s in present.statements)
