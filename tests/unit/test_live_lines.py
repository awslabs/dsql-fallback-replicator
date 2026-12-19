# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The live line's options of the 2026-12-18 redesign (conventions §5): `` · safe to Ctrl-C``
after the elapsed time, never cut (``LiveLine.safe``), and one stage shown under a new label
without its clock started again (``Live.show(keep_clock=True)``)."""

from __future__ import annotations

import io

from dsql_fallback_replicator.cli.live import Live
from dsql_fallback_replicator.cli.live_line import SAFE, LiveLine
from dsql_fallback_replicator.cli.output import WIDTH, cells


def test_the_safe_suffix_follows_the_time_and_the_what_is_cut_first() -> None:
    now = [0.0]
    line = LiveLine(io.StringIO(), "comparing ecommerce.categories (1 of 7)", enabled=False, ticks=lambda: now[0],
                    safe=True)
    now[0] = 1.0
    assert line.text() == "  ◌ comparing ecommerce.categories (1 of 7), 1s · safe to Ctrl-C"
    line.what = "comparing " + "a_very_long_schema_name." * 4 + "orders (1 of 7)"
    text = line.text()
    assert text.endswith(", 1s" + SAFE) and "…" in text and cells(text) == WIDTH
    line.say("saving the result", safe=False)
    assert line.text() == "  ◌ saving the result, 1s"
    line.say("comparing again")                              # None keeps it
    assert not line.safe
    # A form's text takes it too, after its own words.
    formed = LiveLine(io.StringIO(), enabled=False, form=lambda: "waiting for the writes check · 3m 50s left",
                      safe=True)
    assert formed.text() == "  ◌ waiting for the writes check · 3m 50s left" + SAFE


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def test_one_stage_keeps_its_clock_under_a_new_label() -> None:
    clock = _Clock()
    screen = io.StringIO()
    live = Live(screen, clock=clock, interval=3600)
    try:
        live.show("checking the clone and DSQL…")
        clock.now += 16
        live.show("checking the clone and DSQL", keep_clock=True)
        assert screen.getvalue().endswith("  ◌ checking the clone and DSQL, 16s")
        live.show("preparing the clone")                     # a new step: its own clock
        assert screen.getvalue().endswith("  ◌ preparing the clone, 0s")
    finally:
        live.clear()
    # The first show of a step starts the clock, keep_clock or not.
    fresh = Live(io.StringIO(), clock=clock, interval=3600)
    try:
        fresh.show("starting replication", keep_clock=True)
        assert fresh.since == clock.now
    finally:
        fresh.clear()
