# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The live line's options of the 2026-12-18 redesign (conventions §5): `` · safe to Ctrl-C``
after the elapsed time (``LiveLine.safe``), and one stage shown under a new label without its
clock started again (``Live.show(keep_clock=True)``). The decisions of 2026-12-20: A, a run's steps
after its question counted on its one line (``Steps``: ``(2 of 5 done)``), and past 76 cells the
hint goes first, then `` of about``, the words cut last, the count and the time never; C, the
ticking time cyan (SGR 36), the ◌ dim, a fixed wait and the count plain."""

from __future__ import annotations

import io

import pytest

from dsql_fallback_replicator.cli.live import CLEAR, Live
from dsql_fallback_replicator.cli.live_line import SAFE, LiveLine, Steps, line_text, painted
from dsql_fallback_replicator.cli.output import WIDTH, cells, plain
from dsql_fallback_replicator.cli.status_cmd import live_forms


def test_the_safe_suffix_follows_the_time_and_goes_first_past_76_cells() -> None:
    now = [0.0]
    line = LiveLine(io.StringIO(), "comparing ecommerce.categories (1 of 7)", enabled=False, ticks=lambda: now[0],
                    safe=True)
    now[0] = 1.0
    assert line.text() == "  ◌ comparing ecommerce.categories (1 of 7), 1s · safe to Ctrl-C"
    # Past 76 cells the hint goes before a word is cut (decision A of 2026-12-20).
    line.what = "comparing " + "a_very_long_schema_name." * 2 + "x (1 of 7)"
    assert line.text() == f"  ◌ {line.what}, 1s" and cells(line.text()) == WIDTH
    line.what = "comparing " + "a_very_long_schema_name." * 4 + "orders (1 of 7)"
    text = line.text()
    assert text.endswith("…, 1s") and SAFE not in text and cells(text) == WIDTH
    line.say("saving the result", safe=False)
    assert line.text() == "  ◌ saving the result, 1s"
    line.say("comparing again")                              # None keeps it
    assert not line.safe
    # A form's text takes it too, after its own words.
    formed = LiveLine(io.StringIO(), enabled=False, form=lambda: "waiting for the writes check · 3m 50s left",
                      safe=True)
    assert formed.text() == "  ◌ waiting for the writes check · 3m 50s left" + SAFE


def test_a_run_s_steps_count_on_its_one_line_with_one_clock() -> None:
    """Decision A of 2026-12-20: ``(k of n done)`` after the step's words, n fixed at the start, k
    the steps finished; the time is the run's, not the step's; one step alone shows no count."""
    now = [0.0]
    steps = Steps(5, done=1, ticks=lambda: now[0])          # a resumed run: one step done before
    now[0] = 30.0
    line = LiveLine(io.StringIO(), "creating the CDC stream", enabled=False, ticks=lambda: now[0], safe=True,
                    steps=steps)
    with line:
        steps.finished()
        now[0] = 41.0
        assert line.text() == "  ◌ creating the CDC stream (2 of 5 done), 41s · safe to Ctrl-C"
    assert line.elapsed == 11.0                              # the step's own time, for its ✓ line
    steps.finished(9)
    assert steps.count() == (5, 5)                           # never more than n
    assert Steps(1).count() is None and Steps(0).count() is None
    assert LiveLine(io.StringIO(), "restarting replication", enabled=False, ticks=lambda: 0.0,
                    steps=Steps(1, ticks=lambda: 0.0)).text() == "  ◌ restarting replication, 0s"


def test_past_76_cells_the_count_and_the_time_are_never_cut() -> None:
    """Decision A of 2026-12-20: the hint goes first, then the estimate, then a shorter form of
    the words, and only then are the words cut."""
    full = line_text("checking that recent changes convert", "41s", count=(1, 3), about="5m", safe=True)
    assert full == "  ◌ checking that recent changes convert (1 of 3 done), 41s of about 5m"
    assert line_text("saving the final trust report (it takes minutes)", "59m 59s", count=(2, 4)) == \
        "  ◌ saving the final trust report (it takes minutes) (2 of 4 done), 59m 59s"
    forms = ("creating the saved triggers again, then dropping _dfr_meta",
             "creating the triggers again, dropping _dfr_meta")
    assert line_text(forms, "12m 40s", count=(4, 5)) == \
        "  ◌ creating the triggers again, dropping _dfr_meta (4 of 5 done), 12m 40s"
    cut = line_text("x" * 90, "1h 5m", count=(2, 5), about="2h", safe=True)
    assert cut.endswith("… (2 of 5 done), 1h 5m") and cells(cut) == WIDTH
    # A form's last length is cut before its count, its hint and its estimate gone first.
    long = "re-checking a difference in " + "a_very_long_schema_name." * 3 + "orders (12 of 340 done)"
    shown = LiveLine(io.StringIO(), enabled=False, form=lambda: f"{long}, 2m 10s of about 35m{SAFE}").text()
    assert shown.endswith("… (12 of 340 done), 2m 10s") and cells(shown) == WIDTH
    # A countdown cut before its time keeps the space before its ·, its own hint gone first
    # (rollback --apply's writes-check wait with long check names).
    names = "the writes check and the lag check and the dead letters check and the holds check"
    counted = LiveLine(io.StringIO(), enabled=False,
                       form=lambda: f"waiting for {names} · 3m 50s left · Ctrl-C stops").text()
    assert counted.endswith("… · 3m 50s left") and "…·" not in counted and cells(counted) <= WIDTH, counted
    assert counted.startswith("  ◌ waiting for the writes check and ")


@pytest.mark.parametrize(("text", "painted_text"), [
    ("  ◌ creating the CDC stream (2 of 5 done), 41s · safe to Ctrl-C",
     "  \x1b[2m◌\x1b[0m creating the CDC stream (2 of 5 done), \x1b[36m41s\x1b[0m · safe to Ctrl-C"),
    ("  ◌ comparing tables (4 of 7 done, 3 differ), 2m 10s of about 35m · safe to Ctrl-C",
     "  \x1b[2m◌\x1b[0m comparing tables (4 of 7 done, 3 differ), \x1b[36m2m 10s of about 35m\x1b[0m"
     " · safe to Ctrl-C"),
    ("  ◌ comparing app.orders (1 of 7), waiting for replication, 1h 5m",
     "  \x1b[2m◌\x1b[0m comparing app.orders (1 of 7), waiting for replication, \x1b[36m1h 5m\x1b[0m"),
    ("  ◌ waiting for the writes check (about 14:35 UTC) · 3m 50s left · Ctrl-C stops",
     "  \x1b[2m◌\x1b[0m waiting for the writes check (about 14:35 UTC) · \x1b[36m3m 50s left\x1b[0m"
     " · Ctrl-C stops"),
    # A fixed wait does not tick: only the ◌ is painted.
    ("  ◌ getting the clone script from the host, up to 1m 40s",
     "  \x1b[2m◌\x1b[0m getting the clone script from the host, up to 1m 40s"),
])
def test_the_ticking_time_is_cyan_and_the_mark_dim(text: str, painted_text: str) -> None:
    """Decision C of 2026-12-20 (colors 1): the elapsed value and its `` of about`` (or a
    countdown) SGR 36, not bold; the ◌ dim (2); the count and a fixed wait plain. No color, no
    escape at all."""
    assert painted(text, color=True) == painted_text
    assert plain(painted_text) == text and painted(text, color=False) == text


def test_the_live_lines_paint_their_time_only_with_color() -> None:
    now = [0.0]
    screen = io.StringIO()
    with LiveLine(screen, "saving the final status", enabled=True, ticks=lambda: now[0], every=3600, color=True,
                  steps=Steps(4, ticks=lambda: now[0])):
        pass
    assert screen.getvalue().startswith(f"{CLEAR}  \x1b[2m◌\x1b[0m saving the final status (0 of 4 done), "
                                        "\x1b[36m0s\x1b[0m")
    quiet = io.StringIO()
    with LiveLine(quiet, "saving the final status", enabled=True, ticks=lambda: now[0], every=3600):
        pass
    assert "\x1b[" not in quiet.getvalue().replace(CLEAR, "")
    # status --wait's forms are painted the same way: its time cyan, its count plain.
    form = live_forms(None, "reading the status", 4.0, None)[0]     # type: ignore[arg-type]
    assert painted("  ◌ " + form, color=True) == \
        "  \x1b[2m◌\x1b[0m reading the status, \x1b[36m4s\x1b[0m · safe to Ctrl-C"


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def test_start_s_steps_count_on_the_live_line_with_its_time_cyan() -> None:
    """dfr start's Live (decision A and C of 2026-12-20): once it counts, each step shows ``(k of n
    done)`` and the run's time since the count began, cyan with color."""
    clock = _Clock()
    screen = io.StringIO()
    live = Live(screen, clock=clock, interval=3600, color=True)
    try:
        steps = live.counting(3)
        live.show("preparing the clone…")
        assert screen.getvalue().endswith("  \x1b[2m◌\x1b[0m preparing the clone (0 of 3 done), \x1b[36m0s\x1b[0m")
        clock.now += 41
        steps.finished()
        live.show("checking that recent changes convert…")
        assert screen.getvalue().endswith("  \x1b[2m◌\x1b[0m checking that recent changes convert (1 of 3 done), "
                                          "\x1b[36m41s\x1b[0m")
    finally:
        live.clear()
    # A label too long for its line: the words are cut, never the count or the time (no more
    # text[:76], which cut the time off).
    long = Live(io.StringIO(), clock=clock, interval=3600)
    try:
        long.counting(2)
        long.show("preparing " + "app_database_with_a_long_name." * 3)
        drawn = long.stream.getvalue().split(CLEAR)[-1]
        assert drawn.endswith("… (0 of 2 done), 0s") and cells(drawn) == WIDTH
    finally:
        long.clear()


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
