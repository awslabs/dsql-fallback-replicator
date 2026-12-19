# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``setup`` in every form cites no requirement, design section or decision."""

from __future__ import annotations

import re

import pytest

from dsql_fallback_replicator.cli import setup_cmd

from .user_text import _config, references

ENGINES = ("aurora-postgresql", "aurora-mysql")


@pytest.mark.parametrize("form", ["cli", "clone", "cloudformation", "sql"])
@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("platform", ["aurora", "rds"])
@pytest.mark.parametrize("iam", [False, True])
def test_print_setup(form: str, engine: str, platform: str, iam: bool) -> None:
    script = setup_cmd.render(_config(engine, platform, iam), form, "prod.yaml")
    assert references(script) == []


# The guide's sections the tool may cite (D31): by title, never by step number.
GUIDE_TITLES = ("Write the configuration", "Create the AWS resources", "Create the clone", "The first init",
                "Try the conversion without writing", "Start replication", "Rolling back to Aurora",
                "Taking the fallback down")


@pytest.mark.parametrize("form", ["clone", "cli", "cloudformation"])
@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("platform", ["aurora", "rds"])
def test_the_clone_script_cites_the_guide_by_title(engine: str, platform: str, form: str) -> None:
    """The preparation said "(getting started, step 5)": a step number drifts, a title does not (D31).
    The script as it prints: a citation a ``say`` prints has its spaces glued (``_CITE_GLUE``),
    which the wrap turns back into spaces (the preparation's next: is a say since V2-18)."""
    script = setup_cmd.render(_config(engine, platform, False), form, "prod.yaml").replace(setup_cmd._CITE_GLUE, " ")
    if form == "cloudformation":
        assert not re.search(r"\b(?:step|Step) \d", script)
        return
    cited = re.findall(r"\(getting started, ([^)]+)\)", script)
    # The preparation's end cites none since G04: its next: is one line, the clone's precondition
    # first ("once the migration's replication has stopped:"). The clone's end cites none since
    # G05 (G05-clone-ready: "done: clone X is ready", then "next: [host] start replication before
    # <deadline>:"; no guide citation on a default screen). What either cites is still a title.
    assert (cited or form in ("cli", "clone")) and set(cited) <= set(GUIDE_TITLES), cited
    assert not re.search(r"\b(?:step|Step) \d", script)
