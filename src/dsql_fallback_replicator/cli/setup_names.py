# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The names of what the admin scripts create, from the deployment (D12).

Up to five replicators can share one DSQL cluster's account. With one CDC role name for all of
them, a second deployment's ``put-role-policy`` repointed the first one's role at its own stream.
Each name now carries ``h8``, the first 8 hex digits of the SHA-256 of the Kinesis stream's ARN:
one stream, one deployment. The clone's security group alone follows the clone, whose name the
run line may change, so it is a bash expression the script computes when it runs.

The legacy names (``LEGACY``) are what earlier versions created: a script uses one when it exists
and the new one does not.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from types import SimpleNamespace
from typing import ClassVar

from ..config.model import ReplicatorConfig

# On the clone, with the original's name (the clone script puts it there): the teardown deletes
# only a clone that carries it (security review F2).
FALLBACK_TAG = "dfr:fallback-of"


@dataclass(frozen=True)
class SetupNames:
    h8: str                         # sha256(kinesis_stream_arn)[:8]
    cdc_role: str                   # dfr-dsql-cdc-<h8>
    cdc_policy: str                 # dfr-dsql-cdc-kinesis-<h8>
    cfn_stack: str                  # dfr-setup-<h8>
    host_policy: str                # dsql-fallback-replicator-<h8>
    target_policy: str              # dsql-fallback-replicator-target-<h8>
    parameter_group: str            # dfr-<h8>
    # A bash expression, computed when the script runs: the run line may name another clone (OP22).
    SECURITY_GROUP: ClassVar[str] = "dfr-fallback-db-$FALLBACK_CLUSTER"


LEGACY = SimpleNamespace(cdc_role="dfr-dsql-cdc", cdc_policy="dfr-dsql-cdc-kinesis", cfn_stack="dfr-setup",
                         host_policy="dsql-fallback-replicator", parameter_group="dfr-fallback-target")


def h8(kinesis_stream_arn: str) -> str:
    return hashlib.sha256(kinesis_stream_arn.encode()).hexdigest()[:8]


def names(cfg: ReplicatorConfig) -> SetupNames:
    """The deployment's names, from its Kinesis stream."""
    digest = h8(cfg.source.kinesis_stream_arn)
    return SetupNames(h8=digest, cdc_role=f"dfr-dsql-cdc-{digest}", cdc_policy=f"dfr-dsql-cdc-kinesis-{digest}",
                      cfn_stack=f"dfr-setup-{digest}", host_policy=f"dsql-fallback-replicator-{digest}",
                      target_policy=f"dsql-fallback-replicator-target-{digest}", parameter_group=f"dfr-{digest}")


def security_group(clone: str) -> str:
    """The clone's own security group, ``dfr-fallback-db-<clone>``: teardown names it from the
    effective ``target.host``'s label (50-clone.yaml's)."""
    return f"dfr-fallback-db-{clone}"
