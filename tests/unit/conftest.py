# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import copy
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import calltrace, crash, redact, runnable

from . import asking_guard

KINESIS_ARN = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
SECRET_ARN = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbCdEf"

_MINIMAL: dict[str, Any] = {
    "source": {
        "cluster_id": "exampleclusterid0123456789",
        "cdc_stream_id": "str-abc123",
        "kinesis_stream_arn": KINESIS_ARN,
    },
    "target": {
        "engine": "aurora-postgresql",
        "host": "app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com",
        "credentials": {"secret_arn": SECRET_ARN},
    },
}


@pytest.fixture
def minimal() -> dict[str, Any]:
    """The six required inputs and nothing else (requirement 1-3)."""
    return copy.deepcopy(_MINIMAL)


@pytest.fixture(autouse=True)
def _no_remembered_secrets() -> Iterator[None]:
    """A password one test resolves is masked by value in its process (redact.remember): it
    must not mask another test's output."""
    redact.forget_all()
    yield
    redact.forget_all()


asking_guard.install()


@pytest.fixture(autouse=True)
def _no_context(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """No rehearsal context (``runnable.CONTEXT``, batch D, D12) from the shell the tests run in or
    from another test that ran main: each test that wants one sets it."""
    monkeypatch.delenv(runnable.CONTEXT_ENV, raising=False)
    monkeypatch.setattr(runnable, "CONTEXT", None)
    yield


@pytest.fixture(autouse=True)
def _no_call_trace(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """No call trace (``calltrace``, batch D's other5) from the shell the tests run in or from a
    test that ran main with --debug: each test that wants one turns it on."""
    monkeypatch.delenv(calltrace.DEBUG_ENV, raising=False)
    monkeypatch.delenv(calltrace.FAILURES_ENV, raising=False)
    calltrace.reset()
    yield
    calltrace.reset()


@pytest.fixture(autouse=True)
def _asking_last() -> Iterator[None]:
    """Every block a test makes dfr print, on its screens or in what a script or a child printed:
    a command that asks is its last line (``asking_guard``)."""
    asking_guard.problems()
    yield
    found = asking_guard.problems()
    if found:
        pytest.fail("a command that asks is not the last line of its copy block:\n" + "\n".join(found), pytrace=False)


@pytest.fixture(autouse=True)
def crash_directory(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A bug's crash file (``crash.write``) goes to a directory of the test's own, as under the
    unit's LogsDirectory: never the host's ``/var/log/dsql-fallback-replicator/crash``, and never
    the report on standard error that a host without it gets."""
    directory = tmp_path_factory.mktemp("logs") / "crash"
    monkeypatch.setattr(crash, "DIRECTORY", directory)
    monkeypatch.setattr(crash, "context", crash.Context())
    return directory
