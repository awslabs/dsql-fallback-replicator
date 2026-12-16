# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Fixtures for the Appendix A fault matrix: the integration databases plus ``scenario``.

The database fixtures are the integration tests' own (same DSN variables, same skips), and so is
_remove_scratch_dirs, which removes each scenario's state directory after its test.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest

from ..integration.conftest import (  # noqa: F401 - fixtures
    _drop_standins, _remove_scratch_dirs, mysql_target, pg_target, target)
from ..unit import asking_guard
from .harness import Scenario, setup

asking_guard.install()


@pytest.fixture(autouse=True)
def _asking_last() -> Iterator[None]:
    """The asking-last rule here too (tests/unit's conftest has the same): every block a scenario
    makes dfr print keeps a command that asks as its last line (``asking_guard``)."""
    asking_guard.problems()
    yield
    found = asking_guard.problems()
    if found:
        pytest.fail("a command that asks is not the last line of its copy block:\n" + "\n".join(found), pytrace=False)


@pytest.fixture
def scenario(target: Any) -> Iterator[Callable[..., Scenario]]:  # noqa: F811 - the imported fixture
    """``scenario(**config)`` prepares tables, a DSQL stand-in and a first init; dropped afterwards."""
    made: list[Scenario] = []

    def make(**kwargs: Any) -> Scenario:
        made.append(setup(target, **kwargs))
        return made[-1]

    try:
        yield make
    finally:
        for s in made:
            s.drop()
