# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Process exit codes.

These values are part of the operator contract: systemd's RestartPreventExitStatus and
external monitoring depend on them (requirements 1-5, 1-6, 1-12, 18-11, 21-7).
"""

from __future__ import annotations

from enum import IntEnum


class ExitCode(IntEnum):
    """Exit codes for every command except ``status``."""

    OK = 0
    RUNTIME_ERROR = 1
    # Also used by argparse for usage errors: both mean "the operator's input is wrong".
    CONFIG_ERROR = 2
    # ``run`` refused to start because the restart-suppression sentinel exists (8-11).
    SENTINEL = 3
    # ``run`` stopped because rollback froze replication (18-11).
    FROZEN = 4
    INTERRUPTED = 130


class StatusExitCode(IntEnum):
    """Exit codes for ``status``: the verdict itself, so scripts need no parsing (21-7)."""

    READY = 0
    DEGRADED = 1
    BROKEN = 2
    # ``status`` could not produce a verdict (bad configuration, target unreachable).
    UNAVAILABLE = 3
    FROZEN = 4
