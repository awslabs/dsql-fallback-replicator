# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Kinesis Data Streams access through shared-throughput polling only (requirements 3-1, 3-9, 16-3).

``KinesisClient`` is the interface the reader and supervisor use. ``Boto3Kinesis`` talks to
AWS; ``source/fake_kinesis.py`` stands in for tests and fault injection. A client is bound
to one stream: the stream is dedicated to the replicator.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Literal, Optional, Protocol

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError, ReadTimeoutError

from .. import calltrace
from .aws import (KinesisStreamInfo, kinesis_error, parse_stream_summary, server_error, throttled_aws_error,
                  transient_aws_error)

# Throttling is retried by ShardReader with its own backoff, so botocore retries little.
_KINESIS_CONFIG = Config(connect_timeout=10, read_timeout=20, retries={"mode": "standard", "max_attempts": 2})


@dataclass(frozen=True)
class ShardInfo:
    shard_id: str
    parent_shard_id: Optional[str]
    adjacent_parent_shard_id: Optional[str]
    starting_sequence: str
    ending_sequence: Optional[str]          # set once the shard is closed by a split or merge

    @property
    def parents(self) -> tuple[str, ...]:
        return tuple(p for p in (self.parent_shard_id, self.adjacent_parent_shard_id) if p)

    @property
    def is_open(self) -> bool:
        return self.ending_sequence is None


@dataclass(frozen=True)
class KinesisRecord:
    sequence_number: str
    data: bytes
    arrival: datetime                       # ApproximateArrivalTimestamp, UTC
    partition_key: str = ""
    size: int = field(init=False, repr=False, compare=False)    # data and partition key bytes

    def __init__(self, sequence_number: str, data: bytes, arrival: datetime, partition_key: str = "") -> None:
        # Written out to store ``size`` once (it is read for every record: buffer bytes, the fake
        # stream's call size) without a __post_init__ call per record. Frozen: object.__setattr__,
        # as the generated __init__ does.
        set_field = object.__setattr__
        set_field(self, "sequence_number", sequence_number)
        set_field(self, "data", data)
        set_field(self, "arrival", arrival)
        set_field(self, "partition_key", partition_key)
        key_bytes = len(partition_key) if partition_key.isascii() else len(partition_key.encode("utf-8"))
        set_field(self, "size", len(data) + key_bytes)


PositionKind = Literal["TRIM_HORIZON", "AT_TIMESTAMP", "AFTER_SEQUENCE_NUMBER", "AT_SEQUENCE_NUMBER", "LATEST"]


@dataclass(frozen=True)
class IteratorPosition:
    kind: PositionKind
    sequence_number: Optional[str] = None
    timestamp: Optional[datetime] = None

    @classmethod
    def trim_horizon(cls) -> "IteratorPosition":
        return cls("TRIM_HORIZON")

    @classmethod
    def after(cls, sequence_number: str) -> "IteratorPosition":
        return cls("AFTER_SEQUENCE_NUMBER", sequence_number=sequence_number)

    @classmethod
    def at_timestamp(cls, timestamp: datetime) -> "IteratorPosition":
        return cls("AT_TIMESTAMP", timestamp=timestamp)

    def describe(self) -> str:
        if self.sequence_number is not None:
            return f"{self.kind} {self.sequence_number}"
        if self.timestamp is not None:
            return f"{self.kind} {self.timestamp.isoformat()}"
        return self.kind


@dataclass(frozen=True)
class GetRecordsResult:
    records: tuple[KinesisRecord, ...]
    next_iterator: Optional[str]            # None: the shard is closed and fully read
    millis_behind_latest: Optional[int]
    child_shards: tuple[str, ...] = ()


class KinesisError(Exception):
    """Base for Kinesis failures the reader handles.

    Not a ``ReplicatorError``: run retries these without a limit, and a ``ReplicatorError`` from a
    worker ends run. ``stream_arn`` and ``call`` (the API name) let the CLI say which stream and
    call failed when one reaches it (an admin command, or run giving up at start)."""

    def __init__(self, message: str, *, stream_arn: Optional[str] = None, call: Optional[str] = None) -> None:
        super().__init__(message)
        self.stream_arn = stream_arn
        self.call = call


class IteratorExpired(KinesisError):
    """The shard iterator is older than five minutes; get a new one (3-6)."""


class KinesisThrottled(KinesisError):
    """Read or control-plane throughput exceeded; back off and retry (3-8)."""


class ShardNotFound(KinesisError):
    """The shard no longer exists: every record in it is past retention."""


class KinesisUnavailable(KinesisError):
    """Network failure or a server error; transient."""

    server = False      # an HTTP 5xx or a server-side code: AWS's side (E8), not this host's network


class KinesisClient(Protocol):
    stream_arn: str

    def list_shards(self) -> list[ShardInfo]: ...

    def get_shard_iterator(self, shard_id: str, position: IteratorPosition) -> str: ...

    def get_records(self, iterator: str, limit: int) -> GetRecordsResult: ...

    def describe_stream(self) -> KinesisStreamInfo: ...

    def list_stream_consumers(self) -> int: ...



class Boto3Kinesis:
    def __init__(self, stream_arn: str, region: str, session: Optional[boto3.session.Session] = None) -> None:
        self.stream_arn = stream_arn
        session = session or boto3.session.Session(region_name=region)
        self._client = calltrace.attach(session.client("kinesis", region_name=region, config=_KINESIS_CONFIG))

    def _call(self, what: str, fn: Any, **kwargs: Any) -> Any:
        where = {"stream_arn": self.stream_arn, "call": what}
        try:
            return fn(**kwargs)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
            message = exc.response.get("Error", {}).get("Message", code)
            if code == "ExpiredIteratorException":
                raise IteratorExpired(message, **where) from None
            if code == "ResourceNotFoundException":
                raise ShardNotFound(message, **where) from None
            # The same codes aws_error treats as an outage, the generic ones (RequestTimeout,
            # Throttling) included: raised as a ReplicatorError they would end run, uncounted,
            # and systemd would restart it in a loop instead of the reader backing off in place.
            if throttled_aws_error(exc, kinesis=True):
                raise KinesisThrottled(f"{what}: {code}", **where) from None
            if transient_aws_error(exc, kinesis=True):
                failure = KinesisUnavailable(f"{what}: {code or status}", **where)
                failure.server = server_error(exc)
                raise failure from None
            raise kinesis_error(exc, self.stream_arn) from None
        except (EndpointConnectionError, ReadTimeoutError, BotoCoreError) as exc:
            # NoCredentialsError too: an instance metadata outage is retried like a network one.
            raise KinesisUnavailable(f"{what}: {exc}", **where) from None

    def list_shards(self) -> list[ShardInfo]:
        shards: list[ShardInfo] = []
        response = self._call("ListShards", self._client.list_shards, StreamARN=self.stream_arn)
        while True:
            for raw in response.get("Shards", []):
                numbers = raw.get("SequenceNumberRange", {})
                shards.append(ShardInfo(
                    shard_id=raw["ShardId"],
                    parent_shard_id=raw.get("ParentShardId"),
                    adjacent_parent_shard_id=raw.get("AdjacentParentShardId"),
                    starting_sequence=numbers.get("StartingSequenceNumber", ""),
                    ending_sequence=numbers.get("EndingSequenceNumber"),
                ))
            token = response.get("NextToken")
            if not token:
                return shards
            # With NextToken, ListShards rejects StreamARN/StreamName.
            response = self._call("ListShards", self._client.list_shards, NextToken=token)

    def get_shard_iterator(self, shard_id: str, position: IteratorPosition) -> str:
        kwargs: dict[str, Any] = {"StreamARN": self.stream_arn, "ShardId": shard_id,
                                  "ShardIteratorType": position.kind}
        if position.sequence_number is not None:
            kwargs["StartingSequenceNumber"] = position.sequence_number
        if position.timestamp is not None:
            kwargs["Timestamp"] = position.timestamp
        return self._call("GetShardIterator", self._client.get_shard_iterator, **kwargs)["ShardIterator"]

    def get_records(self, iterator: str, limit: int) -> GetRecordsResult:
        response = self._call("GetRecords", self._client.get_records, ShardIterator=iterator, Limit=limit,
                              StreamARN=self.stream_arn)
        records = tuple(
            KinesisRecord(
                sequence_number=raw["SequenceNumber"],
                data=raw["Data"],
                arrival=_utc(raw["ApproximateArrivalTimestamp"]),
                partition_key=raw.get("PartitionKey", ""),
            )
            for raw in response.get("Records", [])
        )
        return GetRecordsResult(
            records=records,
            next_iterator=response.get("NextShardIterator"),
            millis_behind_latest=response.get("MillisBehindLatest"),
            child_shards=tuple(child["ShardId"] for child in response.get("ChildShards", []) or []),
        )

    def describe_stream(self) -> KinesisStreamInfo:
        response = self._call("DescribeStreamSummary", self._client.describe_stream_summary,
                              StreamARN=self.stream_arn)
        return parse_stream_summary(response["StreamDescriptionSummary"])

    def list_stream_consumers(self) -> int:
        count = 0
        kwargs: dict[str, Any] = {"StreamARN": self.stream_arn}
        while True:
            response = self._call("ListStreamConsumers", self._client.list_stream_consumers, **kwargs)
            count += len(response.get("Consumers", []))
            token = response.get("NextToken")
            if not token:
                return count
            kwargs = {"StreamARN": self.stream_arn, "NextToken": token}


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
