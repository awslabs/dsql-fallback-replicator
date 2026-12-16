# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The checks time alone heals, and the waits (rank 6 of the 2026-12-09 CLI benchmark; D10 to D13
and D21 of batch B): when the writes check passes if no write arrives (``→ passes from about``),
which failures heal by waiting, and ``dfr rollback --wait``: it passes, ends on the D95 refusal
when a check gets worse, ends at its time with the force question, refuses before any question
when a failure does not heal, gives its lock back on Ctrl-C, and the look right before the freeze
compares with the wait's last look. Times are the harness's NOW (test_cutback_output) and the
fixed documents of the pass-time math, never compared with the real clock."""

from __future__ import annotations

import argparse
import dataclasses
from datetime import datetime, timedelta
from types import SimpleNamespace
from collections.abc import Callable
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import commands, cutback_cmd, prompt, status_cmd
from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, run_cutback
from dsql_fallback_replicator.cli.main import interrupted_text, parse_args
from dsql_fallback_replicator.cli.output import Checklist, when
from dsql_fallback_replicator.cli.prompt import GO
from dsql_fallback_replicator.errors import ConfigError
from dsql_fallback_replicator.supervisor.health import STALE_CACHE_SECONDS

from .runnable_checks import rendered_problems
from .test_cutback_output import NOW, STATUS_AT, FakeDb, Scenario, config, install, services
from .test_rollback_terminal import FORCE, REASON, ROLLBACK, WAIT_OFFER, Holder, Terminal, holding

LABEL = "/etc/dsql-fallback-replicator/config.yaml"


@pytest.fixture(autouse=True)
def _no_activity_notes_left() -> Any:
    yield
    activity._notes.clear()


# --------------------------------------------------------------------------- the earliest pass (D11)


def doc(updated: str, applied: str, *, canary: Optional[float] = 1.8, behind: Optional[int] = 1200) -> dict[str, Any]:
    """Run's status document as the pass time reads it: written at ``updated``, the last
    application change committed in DSQL at ``applied`` (both fixed: nothing here reads a clock)."""
    return {"updated_at": f"2026-12-11T{updated}+00:00",
            "lag": {"last_applied_at": f"2026-12-11T{applied}+00:00", "canary_seconds": canary,
                    "max_millis_behind": behind}}


def interval(seconds: float) -> Any:
    return SimpleNamespace(evidence=SimpleNamespace(canary_interval_seconds=seconds))


def at(text: str) -> datetime:
    return datetime.fromisoformat(f"2026-12-11T{text}+00:00")


def test_the_writes_pass_at_the_first_status_after_the_window_and_the_minute() -> None:
    """The first status run writes (every minute after the one read) later than the window's edge,
    and no earlier than two clock minutes after the minute run applied the change in: ``rows_1m``
    counts the whole minute before the status."""
    pass_at = cutback_cmd._writes_pass_at
    # The minute bound: applied about 10:04:27.8 (late 1.8s), its minute 10:04, counted by the
    # status of 10:05:30, not by the one of 10:06:30 (the window's edge, 10:04:47.8, is earlier).
    assert pass_at(doc("10:04:30", "10:04:26"), interval(10)) == at("10:06:30")
    # The window's edge: with 90s canaries (180s window), 10:07:27.8: the status of 10:07:30.
    assert pass_at(doc("10:04:30", "10:04:26"), interval(90)) == at("10:07:30")
    # Applied late by the shards (90s behind the stream, more than the canary's 1.8s): the edge
    # is 10:06:16 and the change was applied at 10:05:56, in the minute of 10:05: 10:07:30.
    assert pass_at(doc("10:04:30", "10:04:26", behind=90_000), interval(10)) == at("10:07:30")
    # A change long before the status: the next status, never the one read (k >= 1).
    assert pass_at(doc("10:04:30", "09:00:00"), interval(10)) == at("10:05:30")
    # Neither lag measured: applied when committed.
    assert pass_at(doc("10:04:30", "10:03:59", canary=None, behind=None), interval(10)) == at("10:05:30")
    # Strictly later than the edge: an edge on a status minute is the next one.
    assert pass_at(doc("10:04:30", "10:05:10", canary=None, behind=None), interval(10)) == at("10:07:30")
    # Nothing to say without the change's time or the status's.
    assert pass_at({"updated_at": "2026-12-11T10:04:30+00:00", "lag": {}}, interval(10)) is None
    assert pass_at({"lag": {"last_applied_at": "2026-12-11T10:04:30+00:00"}}, interval(10)) is None
    assert pass_at(doc("10:04:30", "10:04:26") | {"updated_at": "soon"}, interval(10)) is None


def test_the_harness_s_pass_is_two_status_minutes_on() -> None:
    """The scenarios' shape: the change 4s before run's status, applied 1.8s late; their pass is
    the status two minutes later (the minute bound). The status's second is pinned at 30: with
    the real clock's (STATUS_AT is NOW - 12s), a status in the first 3 seconds of its minute has
    the change applied in the minute before, which passes a minute sooner (about 5% of runs
    failed when this test took the clock's second)."""
    status_at = STATUS_AT.replace(second=30)
    found = cutback_cmd._writes_pass_at({"updated_at": status_at.isoformat(), "lag": {
        "last_applied_at": (status_at - timedelta(seconds=4)).isoformat(), "canary_seconds": 1.8,
        "max_millis_behind": 1200}}, config())
    assert found == status_at + timedelta(minutes=2)


# --------------------------------------------------------------------------- what heals (D10)


def quick(monkeypatch: pytest.MonkeyPatch, s: Scenario, *, dry_run: bool = False, alive: bool = True,
          cache: Optional[dict[str, Any]] = None, started: Optional[datetime] = None,
          no_canary: bool = False) -> cutback_cmd._Quick:
    """The quick checks on ``s``, run's status document changed as given: ``alive``, ``cache``
    (its block), ``started`` (run's start), ``no_canary`` (none has reached the target)."""
    install(monkeypatch, s)
    cfg, db = config(), FakeDb(True)
    report = status_cmd.collect(cfg, db, config_label=LABEL)
    report.doc["process"] = {**report.doc["process"], "alive": alive,
                             **({"started_at": started.isoformat()} if started is not None else {})}
    if cache is not None:
        report.doc["cache"] = cache
    if no_canary:
        monkeypatch.setattr(cutback_cmd.canary, "read_live", lambda db: None)
    return cutback_cmd._quick_checks(cfg, db, report, Checklist(), dry_run=dry_run)


def test_which_failures_pass_by_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    writing = Scenario(quiet=(4.0, 4.0))
    found = quick(monkeypatch, writing)
    assert found.writes == "flowing" and found.heals == {"writes"} and found.pass_at is not None
    # The lag while run is alive: too high, or the first canary not in yet.
    assert quick(monkeypatch, Scenario(canary_lag=(9.0, 9.0))).heals == {"lag"}
    assert quick(monkeypatch, Scenario(), no_canary=True).heals == {"lag"}
    # Run not running: neither the lag nor the writes heal.
    stopped = quick(monkeypatch, writing, alive=False)
    assert stopped.lag_kind == "not_running" and stopped.heals == frozenset()
    # Records that wait, dead letters and incomplete transactions never heal by waiting.
    found = quick(monkeypatch, Scenario(quiet=(4.0, 4.0), holds=(1, 1), dlq=(1, 1), incomplete=(1, 1)))
    assert found.heals == {"writes"}
    # A dry run's writes are a look (its warn), never a failure to wait for.
    assert quick(monkeypatch, writing, dry_run=True).heals == frozenset()


def test_a_status_not_written_heals_only_while_run_writes_it(monkeypatch: pytest.MonkeyPatch) -> None:
    late = {"present": True, "updated_at": STATUS_AT.isoformat(), "age_seconds": STALE_CACHE_SECONDS + 30}
    found = quick(monkeypatch, Scenario(), cache=late)
    assert found.writes == "unknown" and found.heals == {"writes"}
    # More than a minute past the limit: something stops run writing it (status says what).
    stale = {**late, "age_seconds": STALE_CACHE_SECONDS + 61}
    assert quick(monkeypatch, Scenario(), cache=stale).heals == frozenset()


@pytest.mark.parametrize(("held", "heals"), [(90.0, True), (600.0, False)])
def test_a_status_not_written_yet_heals_while_run_started_under_two_minutes_ago(held: float, heals: bool) -> None:
    """Without run's status there is no ``started_at`` (only that document carries it): status's
    document, as ``assemble`` builds it, has run's age from the lease, which every start takes
    anew. The check read ``started_at`` alone and never healed right after a start."""
    from dataclasses import replace

    from .test_status import CFG, LABEL as STATUS_LABEL, NOW as STATUS_NOW, inputs

    given = inputs(cache=None)
    lease = replace(given.lease, acquired_at=STATUS_NOW - timedelta(seconds=held))
    report = status_cmd.assemble(CFG, replace(given, lease=lease, cache_age_seconds=None), config_label=STATUS_LABEL,
                                 now=STATUS_NOW)
    process = report.doc["process"]
    assert "started_at" not in process and process["alive"] and process["lease_held_seconds"] == held
    assert cutback_cmd._status_heals(report) is heals


# --------------------------------------------------------------------------- rollback --wait (D12)


class Clock:
    """The terminal's clock, which ``sleep`` (the wait's pause) alone moves on."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def waiting(monkeypatch: pytest.MonkeyPatch, s: Scenario, answers: str, *, wait: Optional[float] = 300.0,
            err: Any = None, sleep: Any = None,
            looks: Optional[Callable[[Callable[..., Any]], Callable[..., Any]]] = None) -> tuple[int, str, Clock]:
    """``dfr rollback --wait`` (``wait`` seconds) with a terminal on both sides, typing ``answers``;
    ``looks``: made from the scenario's status look, the one each look of the rollback gets."""
    install(monkeypatch, s)
    if looks is not None:
        monkeypatch.setattr(cutback_cmd.status_cmd, "collect", looks(status_cmd.collect))
    monkeypatch.setenv("DFR_BY", "ssm-user")
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    db = FakeDb(True)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out, stdin, clock = Terminal(), Terminal(answers), Clock()
    code = run_cutback(config(), found, config_label=LABEL, out=out, options=CutbackOptions(wait=wait), clock=clock,
                       stdin=stdin, gate=GO, err=err, sleep=sleep or clock.sleep)
    return code, out.getvalue(), clock


def phases(taken: list[Holder]) -> list[tuple[list[str], int]]:
    return [(h.phases, h.ended) for h in taken]


def test_a_wait_whose_checks_pass_asks_the_same_questions(monkeypatch: pytest.MonkeyPatch) -> None:
    """The writes stop during the wait: the checks again, every one passing, then the reason and
    the word, as without a failure (no force question: nothing failed to accept)."""
    taken = holding(monkeypatch)
    s = Scenario(quiet=(4.0, 300.0), changes_at="recheck")
    code, text, clock = waiting(monkeypatch, s, "DSQL incident INC-1\nrollback\n")
    assert code == 0 and s.freezes == 1 and clock.slept == [10.0]
    screen, rest = text.split(f"the checks again at {when(NOW, NOW, ago=False)}, after 10s of waiting: every one "
                              "passes\n", 1)
    assert "→ passes from about " in screen and "✗ writes" in screen
    assert rest.startswith("  ✓ lag ") and "  ✓ writes        no application change applied" in rest
    assert FORCE not in text and REASON + ROLLBACK in rest
    assert phases(taken) == [(["at its questions", "waiting for the checks", "at its questions", "rolling back"], 1)]
    # Nothing was accepted for the person: no check forced.
    assert "--force" not in text.split(ROLLBACK, 1)[1]
    assert rendered_problems(text) == []


def test_a_check_that_gets_worse_ends_the_wait_on_the_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)
    s = Scenario(quiet=(4.0, 4.0), dlq=(0, 3), changes_at="recheck")
    code, text, _ = waiting(monkeypatch, s, "DSQL incident INC-1\nrollback\n")
    assert code == 1 and s.freezes == 0 and not s.applies
    assert "rollback refused: 1 check got worse during the wait; nothing changed\n" in text
    assert "  ✗ dead letters  now: 3 records were not applied" in text
    assert REASON not in text and FORCE not in text
    assert phases(taken) == [(["at its questions", "waiting for the checks"], 1)]
    assert activity._notes == ["refused after the wait"]


def test_a_wait_that_runs_out_names_the_check_then_asks_force(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)
    s = Scenario(quiet=(4.0, 4.0))
    code, text, clock = waiting(monkeypatch, s, "\n", wait=30.0)
    assert code == 1 and s.freezes == 0 and clock.slept == [10.0, 10.0, 10.0]
    applied = when(STATUS_AT - timedelta(seconds=4), NOW, ago=False)
    assert (f"the wait ended after 30s:\nthe writes check still fails (last application change applied at "
            f"{applied})\n  ✗ writes ") in text
    # The same force question, declined: nothing accepted, and no --wait offered again.
    assert text.endswith(FORCE + "nothing changed: force was not typed\n")
    assert phases(taken) == [(["at its questions", "waiting for the checks", "at its questions"], 1)]
    assert rendered_problems(text) == []


def test_a_wait_ends_when_a_failure_no_longer_heals(monkeypatch: pytest.MonkeyPatch) -> None:
    """The writes were arriving; then run's status is too late to wait for (more than a minute
    past the limit): waiting does not help any more, and that is not worse than writes arriving."""
    s = Scenario(quiet=(4.0, 4.0))

    def later(collect: Callable[..., Any]) -> Callable[..., Any]:
        def look(*args: Any, **kwargs: Any) -> Any:
            report = collect(*args, **kwargs)
            if s.collects > 1:
                report.doc["cache"] = {"present": True, "updated_at": STATUS_AT.isoformat(),
                                       "age_seconds": STALE_CACHE_SECONDS + 120}
            return report
        return look

    code, text, clock = waiting(monkeypatch, s, "\n", looks=later)
    assert code == 1 and clock.slept == [10.0]
    assert "the wait ended after 10s:\nthe writes check no longer passes by waiting (not measured)\n" in text
    assert text.endswith(FORCE + "nothing changed: force was not typed\n")


def test_a_failure_waiting_does_not_heal_is_refused_before_any_question(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)
    s = Scenario(quiet=(4.0, 4.0), dlq=(2, 2))
    code, text, clock = waiting(monkeypatch, s, "DSQL incident INC-1\nrollback\n")
    assert code == 1 and s.freezes == 0 and clock.slept == []
    # Check again with what was typed (it shows the checks, then asks), not the dry run, a
    # rehearsal it would record; the writes item's remedy is the --wait form too.
    assert text.endswith("\nnot waiting: the dead letters check does not pass by waiting (2 records were\nnot "
                         "applied); nothing changed\n\nnext: fix the items above, then check again:\n"
                         "    dfr rollback --wait 5m\n")
    writes = text.split("  ✗ writes", 1)[1].split("\n  ✗ ", 1)[0]
    assert "    dfr rollback --wait 5m" in writes and "    dfr rollback\n" not in writes + "\n"
    assert FORCE not in text and REASON not in text
    assert phases(taken) == [([], 1)] and activity._notes == ["not waiting"]
    assert rendered_problems(text) == []


def test_a_declined_force_offers_the_wait_for_the_lag_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """The writes' offer is the pass and two minutes (5m at least: WAIT_OFFER); the lag's has no
    time to say, so 10m."""
    code, text, _ = waiting(monkeypatch, Scenario(canary_lag=(9.0, 9.0)), "\n", wait=None)
    assert code == 1 and "→ passes when the lag drops under 5s" in text
    assert text.endswith(FORCE + "nothing changed: force was not typed\n" + WAIT_OFFER.replace("5m", "10m"))


def test_the_freeze_compares_with_the_wait_s_last_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """D95 against what was shown last: the wait saw the writes stop; a change applied after
    that, at the look right before the freeze, refuses the rollback, though writes arriving were
    what the first look showed."""
    s = Scenario(quiet=(4.0, 300.0), changes_at="recheck")

    def restarted(collect: Callable[..., Any]) -> Callable[..., Any]:
        def look(*args: Any, **kwargs: Any) -> Any:
            if s.collects == 2:                     # the next one is the look right before the freeze
                s.quiet = (4.0, 2.0)
            return collect(*args, **kwargs)
        return look

    code, text, _ = waiting(monkeypatch, s, "DSQL incident INC-1\nrollback\n", looks=restarted)
    assert s.collects == 3 and code == 1 and s.freezes == 0, text
    tail = text.split(ROLLBACK, 1)[1]
    assert tail.startswith("rollback refused: ") and "writes" in tail


def test_ctrl_c_during_the_wait_gives_the_lock_back_and_says_nothing_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    taken = holding(monkeypatch)

    def interrupted(seconds: float) -> None:
        raise KeyboardInterrupt

    prompt.reset()
    s = Scenario(quiet=(4.0, 4.0))
    with pytest.raises(KeyboardInterrupt):
        waiting(monkeypatch, s, "\n", sleep=interrupted)
    assert phases(taken) == [(["at its questions", "waiting for the checks"], 1)] and s.freezes == 0
    # D21: no question answered yet (the wait comes before force): nothing is frozen before the word.
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: True)
    args = parse_args([LABEL, "rollback", "--wait", "5m"])
    assert interrupted_text(args, "write", terminal=True) == "\nstopped (Ctrl-C) at the checks: nothing changed"
    prompt.reset()


def test_the_wait_counts_down_on_its_live_line(monkeypatch: pytest.MonkeyPatch) -> None:
    """STYLE rules 7 and 33: on the terminal's standard error, what it waits for, about when it
    passes, the time left and how to stop; the screen (standard output) has none of it."""
    err = Terminal()
    s = Scenario(quiet=(4.0, 4.0))
    _, text, _ = waiting(monkeypatch, s, "\n", wait=30.0, err=err)
    passes = when(cutback_cmd._writes_pass_at(status_cmd.collect(config(), FakeDb(True), config_label=LABEL).doc,
                                              config()), NOW, ago=False)
    # 76 terminal cells ('·' takes 2 on an ambiguous-wide terminal): "(about …)" is shortened to
    # "(~…)" before anything is cut, the Ctrl-C hint never.
    assert f"waiting for the writes check (~{passes}) · 30s left · Ctrl-C stops" in err.getvalue()
    assert "waiting for" not in text and "Ctrl-C stops" not in text


@pytest.mark.parametrize(("labels", "left"), [(["writes"], 1790.0), (["lag", "writes"], 1790.0),
                                              (["lag"], 5.0), (["lag", "writes"], 59.0)])
def test_the_wait_s_live_line_fits_76_cells_and_keeps_its_ctrl_c_hint(monkeypatch: pytest.MonkeyPatch,
                                                                     labels: list[str], left: float) -> None:
    """The wait's line in every length it can take, measured as a terminal draws it (``cells``):
    what it waits for (``the writes check``, ``the lag and writes checks``: STYLE rule 33), the
    pass's time while it fits, the time left and ``Ctrl-C stops``, whole."""
    from dsql_fallback_replicator.cli.live_line import LiveLine
    from dsql_fallback_replicator.cli.output import cells

    monkeypatch.setattr(cutback_cmd, "_now", lambda: NOW)
    lines: list[str] = []

    class Line(LiveLine):
        def __init__(self, stream: Any, *, form: Any, **kwargs: Any) -> None:
            super().__init__(stream, form=form, enabled=False)
            lines.append(self.text())

    monkeypatch.setattr(cutback_cmd, "LiveLine", Line)
    class Stop(Exception):
        pass

    def stop(seconds: float) -> None:
        raise Stop

    quick = SimpleNamespace(pass_at=NOW + timedelta(minutes=4) if "writes" in labels else None, heals=frozenset())
    found = SimpleNamespace(quick=quick, checks=SimpleNamespace(
        failures=[cutback_cmd.Check("fail", label, "x") for label in labels]))
    options = CutbackOptions(wait=left)                 # the time left at the first paint
    live = SimpleNamespace(stream=Terminal(), enabled=True, color=False)
    with pytest.raises(Stop):
        cutback_cmd._wait(config(), FakeDb(True), None, options, None, None, found, LABEL, Terminal(), False,  # type: ignore[arg-type]
                          0.0, Clock(), False, live=live, sleep=stop)
    [line] = lines
    named = "the writes check" if labels == ["writes"] else "the lag check" if labels == ["lag"] else \
        "the lag and writes checks"
    assert line.startswith(f"  ◌ waiting for {named}") and line.endswith(" left · Ctrl-C stops"), line
    assert cells(line) <= 76, (cells(line), line)


# --------------------------------------------------------------------------- the usage errors (D12)


def rollback_args(*words: str) -> argparse.Namespace:
    return parse_args([LABEL, "rollback", *words])


@pytest.mark.parametrize("words,given", [
    (("--apply", "--reason", "x"), "--apply"), (("--dry-run",), "--dry-run"), (("--json",), "--json"),
    (("--yes",), "--yes"), (("--dry-run", "--json"), "--dry-run and --json")])
def test_wait_is_for_rollback_alone_in_a_terminal(monkeypatch: pytest.MonkeyPatch, words: tuple[str, ...],
                                                  given: str) -> None:
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: True)
    with pytest.raises(ConfigError) as caught:
        commands._refuse_wait(rollback_args("--wait", "5m", *words))
    error = caught.value
    assert error.exit_code == 2 and error.what == commands.WAIT_ALONE
    assert error.why == f"it was given with {given}" and [c.text for c in error.commands] == ["dfr rollback --wait 5m"]


def test_wait_without_a_terminal_is_a_usage_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Refused once the configuration is loaded, before the target is opened."""
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: False)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: config())
    monkeypatch.setattr(commands, "default_services", lambda cfg: pytest.fail("opened"), raising=False)
    with pytest.raises(ConfigError) as caught:
        commands.cmd_rollback(rollback_args("--wait", "90s"))
    assert caught.value.exit_code == 2 and caught.value.why == "standard input or output is not a terminal here"
    assert [c.text for c in caught.value.commands] == ["dfr rollback --wait 90s"]
    # In a terminal, alone: no error; without --wait, nothing to refuse.
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: True)
    commands._refuse_wait(rollback_args("--wait", "5m"))
    commands._wait_needs_terminal(rollback_args("--wait", "5m"))
    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: False)
    commands._refuse_wait(rollback_args())
    commands._wait_needs_terminal(rollback_args())


@pytest.mark.parametrize("value", ["10s", "31m", "2h"])
def test_the_wait_s_bounds(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        rollback_args("--wait", value)
    assert caught.value.code == 2 and "must be from 30s to 30m" in capsys.readouterr().err


def test_the_wait_s_value_reaches_the_options() -> None:
    assert rollback_args("--wait", "5m").wait == 300.0 and rollback_args().wait is None
    assert dataclasses.replace(CutbackOptions(), wait=60.0).wait == 60.0


@pytest.mark.parametrize("minutes", range(0, 40))
def test_each_offered_wait_parses_as_printed(monkeypatch: pytest.MonkeyPatch, minutes: int) -> None:
    """``_wait_for``'s time, the writes' pass ``minutes`` away (or none): 5m to 30m, else 10m, a
    value --wait takes (d108's allow line for the command built at run time)."""
    pass_at = NOW + timedelta(minutes=minutes)
    monkeypatch.setattr(cutback_cmd, "_now", lambda: NOW)
    writes = cutback_cmd.Check("fail", "writes", "the application still writes to DSQL: ...")
    found = SimpleNamespace(quick=SimpleNamespace(pass_at=pass_at), checks=SimpleNamespace(failures=[writes]))
    text = cutback_cmd._wait_for(found)  # type: ignore[arg-type]
    assert text == f"{min(30, max(5, minutes + 2))}m"
    assert 30 * 60 >= rollback_args("--wait", text).wait >= 5 * 60
    lag = SimpleNamespace(quick=SimpleNamespace(pass_at=None), checks=SimpleNamespace(failures=[
        cutback_cmd.Check("fail", "lag", "replication lag is at least 9.0s")]))
    assert cutback_cmd._wait_for(lag) == "10m"  # type: ignore[arg-type]


@pytest.mark.parametrize("seconds", [30.0, 90.0, 300.0, 1800.0, 86400.0])
def test_the_typed_again_wait_parses(seconds: float) -> None:
    word = commands._wait_word(seconds)
    if seconds <= 1800:
        assert rollback_args("--wait", word).wait == seconds
    assert parse_args([LABEL, "status", "--wait", "--timeout", word]).timeout == seconds
