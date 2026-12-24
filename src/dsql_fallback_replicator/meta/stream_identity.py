# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Which DSQL cluster, CDC stream and Kinesis stream this state store belongs to (7-13, 17-11-3).

Checkpoints are only meaningful for the exact Kinesis stream they were taken on. A stream
deleted and re-created under the same name has new shard sequences; reading it from old
checkpoints would silently skip changes. The Kinesis creation time catches that.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..runnable import dfr, rebuild_after_stream_replaced_commands
from ..source.aws import KinesisStreamInfo
from ..target.db import TargetDb, as_utc, to_db_time

# A DSQL CDC stream's id (StreamId in botocore's dsql model). The recorded one goes into the
# teardown record and from there into the admin shell's teardown script (finding F1).
STREAM_ID = re.compile(r"[a-z0-9]{26}")


@dataclass(frozen=True)
class StreamIdentity:
    dsql_cluster_id: str
    cdc_stream_id: str
    kinesis_arn: str
    kinesis_created_at: datetime
    target_engine: str

    def same_as(self, other: "StreamIdentity") -> bool:
        return not differences(self, other)


def expected_identity(cfg: ReplicatorConfig, kinesis: KinesisStreamInfo) -> StreamIdentity:
    return StreamIdentity(
        dsql_cluster_id=cfg.source.cluster_id,
        cdc_stream_id=cfg.source.cdc_stream_id or "",      # left out: init and run put in the one found or recorded
        kinesis_arn=cfg.source.kinesis_stream_arn,
        kinesis_created_at=kinesis.created_at,
        target_engine=cfg.target.engine,
    )


def _millis(moment: datetime) -> int:
    utc = as_utc(moment)
    assert utc is not None
    return int(utc.timestamp() * 1000)


def differences(stored: StreamIdentity, expected: StreamIdentity) -> list[str]:
    found = []
    if stored.dsql_cluster_id != expected.dsql_cluster_id:
        found.append(f"DSQL cluster: recorded {stored.dsql_cluster_id}, configured {expected.dsql_cluster_id}")
    if stored.target_engine != expected.target_engine:
        found.append(f"target engine: recorded {stored.target_engine}, configured {expected.target_engine}")
    if stored.cdc_stream_id != expected.cdc_stream_id:
        found.append(f"CDC stream: recorded {stored.cdc_stream_id}, configured {expected.cdc_stream_id}")
    if stored.kinesis_arn != expected.kinesis_arn:
        found.append(f"Kinesis stream: recorded {stored.kinesis_arn}, configured {expected.kinesis_arn}")
    elif _millis(stored.kinesis_created_at) != _millis(expected.kinesis_created_at):
        found.append(
            f"Kinesis stream {stored.kinesis_arn} was re-created: recorded creation time "
            f"{as_utc(stored.kinesis_created_at):%Y-%m-%d %H:%M:%S} UTC, now "
            f"{as_utc(expected.kinesis_created_at):%Y-%m-%d %H:%M:%S} UTC"
        )
    return found


# Another cluster or engine: forget this setup's replication state, and init again as the first time.
OTHER_SETUP_COMMANDS = (dfr("admin", "state", "reset"), dfr("init", "--confirm-migration-complete"))


# One dfr deployment per database that exists now (target.existing, NC-61): no reset is offered.
ONE_PER_DATABASE = ("one dfr deployment per database: give this one a database of its own "
                    "(runbook, Using an existing database)")


def mismatch_error(stored: StreamIdentity, expected: StreamIdentity, *,
                   existing: Optional[str] = None) -> Optional[ReplicatorError]:
    """A configuration error, exit 2, like a missing identity: every start of run meets it again
    until the operator acts, and counted as a crash it wrote the sentinel within a minute.
    ``existing`` (target.existing): another setup's ``_dfr_meta`` is another deployment's, on a
    database others use; it is refused without the reset (NC-61)."""
    found = differences(stored, expected)
    if not found:
        return None
    why = "\n".join(found)
    other = stored.dsql_cluster_id != expected.dsql_cluster_id or stored.target_engine != expected.target_engine
    if other and existing:
        what = ", ".join(line.split(":", 1)[0] for line in found)
        return ConfigError(
            f"this _dfr_meta belongs to another replication setup ({what}): another dfr deployment uses {existing}",
            why=why,
            action=ONE_PER_DATABASE,
        )
    if other:
        return ConfigError(
            "this _dfr_meta belongs to a different replication setup",
            why=why,
            action="check the configuration; if the change is intended, start over (all replication state is "
                   "discarded)",
            commands=OTHER_SETUP_COMMANDS,
        )
    return ConfigError(
        "the CDC or Kinesis stream was replaced since init",
        why=why + "\nExisting checkpoints belong to the old stream; changes in between may be missing",
        action="accept the new stream and read all it holds, start replication, then load every table again "
               "(runbook, CDC stream FAILED)",
        commands=rebuild_after_stream_replaced_commands(),
    )


def read_identity(db: TargetDb) -> Optional[StreamIdentity]:
    """The recorded identity, None when there is none. A configuration error, exit 2, like a
    mismatch, when its CDC stream id is not a DSQL stream id (``STREAM_ID``): init and dfr admin
    checkpoint reset record the stream DSQL answered for, so such a row was changed by someone
    else, and its id would reach the admin shell's teardown script (finding F1)."""
    row = db.fetchone(
        "SELECT dsql_cluster_id, cdc_stream_id, kinesis_arn, kinesis_created_at, target_engine "
        f"FROM {db.dialect.meta('stream_identity')} WHERE id = 1"
    )
    if row is None:
        return None
    if not isinstance(row[1], str) or not STREAM_ID.fullmatch(row[1]):
        raise ConfigError(
            "_dfr_meta.stream_identity names a CDC stream that is not a DSQL stream",
            why=f"recorded {str(row[1])[:80]!r}; a DSQL stream id is 26 lower-case letters and digits",
            action="find out who changed _dfr_meta; to start over (all replication state is discarded)",
            commands=OTHER_SETUP_COMMANDS,
        )
    created = as_utc(row[3])
    assert created is not None
    return StreamIdentity(row[0], row[1], row[2], created, row[4])


def record_identity(db: TargetDb, identity: StreamIdentity) -> None:
    """Insert the identity. Never overwrites: a different identity must go through mismatch_error."""
    d = db.dialect
    db.execute(
        f"INSERT INTO {d.meta('stream_identity')} "
        "(id, dsql_cluster_id, cdc_stream_id, kinesis_arn, kinesis_created_at, target_engine, recorded_at) "
        f"VALUES (1, %s, %s, %s, %s, %s, {d.now})",
        (
            identity.dsql_cluster_id,
            identity.cdc_stream_id,
            identity.kinesis_arn,
            to_db_time(identity.kinesis_created_at, d),
            identity.target_engine,
        ),
    )
    db.commit()


def require_identity_for_run(stored: Optional[StreamIdentity], expected: StreamIdentity) -> None:
    if stored is None:
        # A configuration error, exit 2: restarting the replicator cannot record it (init does), and
        # as a crash it wrote the sentinel within a minute.
        raise ConfigError(
            "init has not recorded the stream identity",
            why="the replicator reads only the Kinesis stream init recorded for this _dfr_meta",
            action="init records it; then start replication",
            commands=(dfr("init"), dfr("start")),
        )
    error = mismatch_error(stored, expected)
    if error is not None:
        raise error
