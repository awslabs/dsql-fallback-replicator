# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""External dependencies of a command, bundled so tests can substitute them."""

from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Optional

from . import calltrace, host, readonly
from .apply.applier import KillPoint, env_kill_point
from .config.model import ReplicatorConfig
from .sentinel import Sentinel
from .source.aws import AwsResources, Boto3Resources
from .source.kinesis import Boto3Kinesis, KinesisClient
from .supervisor.metrics import CloudWatchSink, MetricsSink, Notifier, SnsNotifier
from .supervisor.verify_process import VerifyConnectors
from .target.connect import open_target
from .target.credentials import CredentialResolver
from .target.db import TargetDb


@dataclass
class Services:
    aws: AwsResources
    resolver: CredentialResolver
    identity_factory: Callable[[], host.ProcessIdentity] = host.current_identity
    pid_alive: Callable[[int], bool] = host.pid_alive
    kinesis_factory: Optional[Callable[[ReplicatorConfig], KinesisClient]] = None
    kill_point: KillPoint = env_kill_point
    idle_sleep: float = 1.0
    state_dir: Optional[Path] = None         # sentinel directory; None: DFR_STATE_DIR / STATE_DIRECTORY / ~/.local/state
    dsql_factory: Optional[Callable[[ReplicatorConfig], TargetDb]] = None
    metrics_factory: Optional[Callable[[ReplicatorConfig], Optional[MetricsSink]]] = None
    notifier_factory: Optional[Callable[[ReplicatorConfig], Optional[Notifier]]] = None
    hard_exit: Callable[[int], None] = os._exit   # the watchdog's exit: no cleanup can hang (8-15)
    job_intervals: Optional[dict[str, float]] = None   # tests: shorter supervisor job intervals
    # verify.isolation: process opens its own connections; tests give a picklable DSQL stand-in.
    verify_dsql_factory: Optional[Callable[[ReplicatorConfig], TargetDb]] = None

    def sentinel(self, cfg: ReplicatorConfig) -> Sentinel:
        return Sentinel.for_config(cfg, self.state_dir)

    @cached_property
    def identity(self) -> host.ProcessIdentity:
        """Resolved on first use: off EC2 the metadata lookup can take a second."""
        return self.identity_factory()

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> TargetDb:
        creds = cfg.target.admin_credentials if admin and cfg.target.admin_credentials else cfg.target.credentials
        return open_target(cfg.target, creds, resolver=self.resolver, region=cfg.source.effective_region)

    def kinesis(self, cfg: ReplicatorConfig) -> KinesisClient:
        if self.kinesis_factory is not None:
            return self.kinesis_factory(cfg)
        return Boto3Kinesis(cfg.source.kinesis_stream_arn, cfg.source.effective_region)

    def open_dsql(self, cfg: ReplicatorConfig) -> TargetDb:
        if self.dsql_factory is not None:
            return self.dsql_factory(cfg)
        from .source.dsql_conn import open_dsql

        return open_dsql(cfg)

    def verify_connectors(self, cfg: ReplicatorConfig) -> VerifyConnectors:
        """For the verification process (D69): it cannot use this object's factories."""
        return VerifyConnectors(cfg, self.verify_dsql_factory)

    def metrics(self, cfg: ReplicatorConfig) -> Optional[MetricsSink]:
        """None while a read-only command runs (design S2): nothing is put to CloudWatch."""
        if readonly.active() is not None:
            return None
        if self.metrics_factory is not None:
            return self.metrics_factory(cfg)
        if not cfg.observability.cloudwatch_enabled:
            return None
        return CloudWatchSink(_boto_client("cloudwatch", cfg.source.effective_region))

    def notifier(self, cfg: ReplicatorConfig) -> Optional[Notifier]:
        """None while a read-only command runs (design S2): nothing is published to SNS."""
        if readonly.active() is not None:
            return None
        if self.notifier_factory is not None:
            return self.notifier_factory(cfg)
        topic = cfg.observability.sns_topic_arn
        if not topic:
            return None
        # The topic may be in another Region than the source (one topic for several deployments).
        return SnsNotifier(_boto_client("sns", cfg.observability.sns_region or cfg.source.effective_region), topic)


def _boto_client(name: str, region: str) -> object:
    import boto3
    from botocore.config import Config

    return calltrace.attach(boto3.session.Session(region_name=region).client(
        name, config=Config(connect_timeout=5, read_timeout=10, retries={"mode": "standard", "max_attempts": 3})))


def default_services(cfg: ReplicatorConfig) -> Services:
    return Services(aws=Boto3Resources(cfg.source.effective_region), resolver=CredentialResolver())
