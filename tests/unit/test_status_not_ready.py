# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Status answers "is it safe to roll back now?" (the live test of 2026-12-25). It said ``READY``,
exit 0, two seconds before the rollback's checks refused with ``6 tables are not verified yet``; and
once a first ``dfr start`` was refused, ``status --wait`` waited up to a day ``for replication to run
again``, which nothing would start. Tables without a verification result are a reason of the
assessment (``not_verified``), which sends no notice and logs no warning; replication never started,
or stopped on purpose, ends the wait at once; and a re-check says when it is due."""

from __future__ import annotations

import copy
import io
import json
from dataclasses import replace
from datetime import timedelta
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator.cli import status_cmd
from dsql_fallback_replicator.cli.output import cells
from dsql_fallback_replicator.cli.status_cmd import render, to_json
from dsql_fallback_replicator.supervisor.health import Verdict, evaluate, stays_stopped

from .runnable_checks import rendered_problems
from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, ROUND, VERIFIED, inputs
from .test_status import report as cached
from .test_status_service import CRASHING, DISABLED, EXIT_2, NEVER, RUNNING, STOPPED
from .test_status_service import report as of_unit
from .test_status_wait import ready, wait
from .test_verdict_debounce import NOW as THEN
from .test_verdict_debounce import doc, told


def _cache(**verify: Any) -> dict[str, Any]:
    return {**copy.deepcopy(CACHE), "verify": {**copy.deepcopy(ROUND), **verify}}


# --------------------------------------------------------------------------- tables not compared yet (A2)


def test_a_later_round_of_tables_that_matched_stays_ready() -> None:
    """The rollback asks for a result, not for this round's: a periodic round keeps READY."""
    later = cached(cache=_cache(verified=46, unverified=0, round_tables_left=40, first_round_started_at=None))
    assert later.exit_code == 0 and render(later) == "READY  replication is current; every table matches DSQL"


def test_the_one_step_is_the_wait_and_the_json_agrees() -> None:
    result = cached(cache=_cache(tables=7, verified=1, unverified=6, round_tables_left=6))
    assert render(result).splitlines() == [
        "DEGRADED  not ready to roll back yet: comparing tables (1 of 7 done)",
        "",
        "next: [host] wait until every table is compared:",
        "    dfr status --wait"]
    document = to_json(result)
    assert (document["verdict"], document["exit_code"]) == ("DEGRADED", 1)
    assert [reason["code"] for reason in document["reasons"]] == ["not_verified"]


def test_broken_or_frozen_do_not_say_it_too() -> None:
    for kwargs in ({"alive": False}, {"frozen": True}):
        assert "not_verified" not in cached(cache=_cache(), **kwargs).assessment.codes


FIRST_ROUND = {**doc(), "verify": {**ROUND, "oldest_last_match_at": (THEN - timedelta(minutes=34)).isoformat(),
                                   "first_round_started_at": (THEN - timedelta(hours=2)).isoformat()}}
UNVERIFIED = evaluate(FIRST_ROUND, now=THEN)
WHOLE = evaluate({**doc(), "verify": {**VERIFIED, "oldest_last_match_at": THEN.isoformat()}}, now=THEN)
HOLD = evaluate({**FIRST_ROUND, "counts": {"hold": 2, "hold_oldest_seconds": 300, "dlq_pending": 0,
                                           "incomplete_tx": 0}}, now=THEN)
DEAD_LETTERS = evaluate({**FIRST_ROUND, "counts": {"hold": 0, "dlq_pending": 50, "incomplete_tx": 0}}, now=THEN)


def _levels(run: Any) -> list[tuple[str, list[str], str]]:
    events = [json.loads(line) for line in run.out.getvalue().splitlines() if '"msg": "verdict"' in line]
    return [(event["verdict"], event["codes"], event["level"]) for event in events]


def test_the_first_round_sends_no_notice_and_logs_no_warning() -> None:
    assert UNVERIFIED.verdict is Verdict.DEGRADED and UNVERIFIED.codes == ("not_verified",)
    assert UNVERIFIED.told.verdict is Verdict.READY and UNVERIFIED.told.codes == ()
    subjects, run = told((UNVERIFIED, 0), (UNVERIFIED, 60), (UNVERIFIED, 120), (WHOLE, 180), (UNVERIFIED, 240),
                         (UNVERIFIED, 360))
    assert subjects == []
    assert _levels(run) == [("DEGRADED", ["not_verified"], "INFO"), ("READY", [], "INFO"),
                            ("DEGRADED", ["not_verified"], "INFO")]


def test_another_problem_in_the_first_round_is_told_as_before() -> None:
    subjects, run = told((UNVERIFIED, 0), (HOLD, 60), (HOLD, 120), (UNVERIFIED, 180))
    assert subjects == ["replication DEGRADED", "replication READY"]
    assert _levels(run)[1] == ("DEGRADED", ["hold", "not_verified"], "WARNING")
    # The recovery is told, and says that a rollback is not possible yet.
    assert "43 of 46 tables not verified yet [not_verified]" in run.sent[1][1]
    assert told((UNVERIFIED, 0), (DEAD_LETTERS, 60))[0] == ["replication BROKEN"]
    # Never told once: a hold that clears within the minute.
    assert told((UNVERIFIED, 0), (HOLD, 60), (UNVERIFIED, 120))[0] == []


def test_the_wait_goes_on_over_the_first_round_and_ends_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    round_ = cached(cache=_cache(), cfg=NOTIFIED)
    assert status_cmd.needs_action(round_) == () and not status_cmd.wait_ended(round_)
    code, out, _, ticks = wait(monkeypatch, [round_, round_, ready()])
    assert code == 0 and ticks.slept == [10.0, 10.0]
    assert out == "READY  replication is current; every table matches DSQL\n"


# --------------------------------------------------------------------------- never started (A3)

FRESH = replace(inputs(alive=False).lease, owner_id=None, heartbeat_at=None, heartbeat_seq=0)


def _fresh(state: Any = NEVER, **changes: Any) -> Any:
    """Init passed, dfr start refused before replication started."""
    base = replace(inputs(alive=False, cache=None, progress={}), lease=FRESH, unit=state)
    return status_cmd.assemble(changes.pop("cfg", CFG), replace(base, **changes), config_label=LABEL, now=NOW)


def test_never_started_is_not_yet_with_dfr_start(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _fresh().never_started
    monkeypatch.setattr(status_cmd, "collect", lambda *args, **kwargs: _fresh())
    monkeypatch.setattr(status_cmd, "sentinel_inputs", lambda *args: {})
    monkeypatch.setattr(status_cmd, "host_inputs", lambda: {})
    services: Any = type("Opens", (), {"open_target": lambda self, cfg: io.StringIO(), "state_dir": None})()

    def shown(**options: Any) -> tuple[int, str]:
        def never(seconds: float) -> None:
            raise AssertionError("it waited for a start nobody asked for")

        out = io.StringIO()
        code = status_cmd.run_status(CFG, services, config_label=LABEL, out=out, err=io.StringIO(), now=lambda: NOW,
                                     sleep=never, **options)
        return code, out.getvalue()

    screen = ("UNAVAILABLE  not yet: replication has not started\n"
              "\n"
              "next: [host] start replication:\n"
              "    dfr start\n")
    assert shown() == (3, screen)
    assert shown(wait=86_400.0) == (3, screen)
    code, text = shown(as_json=True)
    document = json.loads(text)
    assert code == document["exit_code"] == 3 and document["error"]["what"] == host_state.NOT_STARTED
    assert [command["text"] for command in document["error"]["commands"]] == ["dfr start"]


@pytest.mark.parametrize("why,changes", [
    ("no systemd on this host", {"state": None}),
    ("the unit ran", {"state": STOPPED}),
    ("the unit runs", {"state": RUNNING}),
    ("the lease was taken", {"lease": replace(FRESH, heartbeat_seq=1)}),
    ("a line of a run", {"last_run": object()}),
    ("a status document", {"cache": copy.deepcopy(CACHE)}),
    ("a shard read", {"progress": inputs().progress}),
    ("the restart stop", {"sentinel_present": True}),
])
def test_never_started_is_not_claimed_when_it_is_not_certain(why: str, changes: dict[str, Any]) -> None:
    if why == "a line of a run":
        from .test_status_service import LAST_RUN

        changes = {"last_run": LAST_RUN}
    assert not _fresh(**changes).never_started, why


# --------------------------------------------------------------------------- stopped on purpose (A3, A4)


def test_stopped_on_purpose_says_since_when_and_a_crash_keeps_its_words() -> None:
    stopped = of_unit(STOPPED)
    assert stopped.exit_code == 2
    assert render(stopped).splitlines()[0] == "BROKEN  replication is stopped (since 14:30 UTC)"
    assert render(stopped).splitlines()[-1] == "    dfr start"
    yesterday = replace(STOPPED, since=NOW - timedelta(days=1), exited_at=NOW - timedelta(days=1))
    assert render(of_unit(yesterday)).splitlines()[0] == f"BROKEN  replication is stopped (since {yesterday.since:%Y-%m-%d} 14:32 UTC)"
    for other in (CRASHING, EXIT_2, NEVER, None):
        assert "BROKEN  replication is stopped" not in render(of_unit(other)), other
        assert "replication is stopped" not in json.dumps(to_json(of_unit(other))["reasons"]), other


@pytest.mark.parametrize("state,ends", [(STOPPED, True), (DISABLED, True), (EXIT_2, True), (CRASHING, False),
                                        (None, False), (RUNNING, False)])
def test_the_wait_ends_only_when_nothing_starts_it_again(monkeypatch: pytest.MonkeyPatch, state: Any,
                                                         ends: bool) -> None:
    down = of_unit(state)
    assert stays_stopped(down.doc) is ends
    code, out, _, ticks = wait(monkeypatch, [down, ready()])
    if ends:
        assert code == 2 and ticks.slept == [] and out == render(down) + "\n"
        assert "    dfr start" in out or "    dfr check" in out, out
    else:
        assert code == 0 and ticks.slept == [10.0]


# --------------------------------------------------------------------------- the re-check's time (A5)


def _recheck(minutes: Optional[float], **verify: Any) -> dict[str, Any]:
    at = None if minutes is None else (NOW + timedelta(minutes=minutes)).isoformat()
    return _cache(**{**dict(tables=7, verified=1, unverified=6, round_tables_left=6,
                            rechecking={"table": "app.a", "recheck_at": at, "keys": 6, "tables": 6}), **verify})


@pytest.mark.parametrize("minutes,words", [(5, "re-checking at 14:37 UTC"), (-1, "re-checking"), (None, "re-checking")])
def test_a_re_check_says_when_it_is_due(minutes: Optional[float], words: str) -> None:
    result = cached(cache=_recheck(minutes), cfg=NOTIFIED)
    assert render(result).splitlines()[0] == f"DEGRADED  not ready to roll back yet: {words} (1 of 7 done)"
    assert words + " (1 of 7 done)" in status_cmd.live_forms(result, "", 65.0, NOW)[0]


def test_the_time_gives_way_where_it_does_not_fit() -> None:
    """A count too long for the time beside it: the short form, never a line over 76 cells."""
    for tables in (7, 46, 9_999_999):
        for differ in (0, 3):
            result = cached(cache=_recheck(5, tables=tables, verified=tables - 6, mismatching=differ,
                                           mismatching_tables=["app.a"] * differ, round_eta_seconds=300),
                            cfg=NOTIFIED)
            screen = render(result)
            assert cells(screen.splitlines()[0]) <= 76 and "re-checking" in screen.splitlines()[0], screen
            assert rendered_problems(screen, strict_width=True) == []
            assert "re-checking" in status_cmd.live_forms(result, "", 7_265.0, NOW)[-1]
