# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Status and the commands in progress, and ``dfr status --wait`` (rank 2 (2) and rank 6 of the
2026-12-09 CLI benchmark; D8 and D13 of batch B): a ``·`` row for a command its lock proves, a
``!`` row for one left over (for a day after its start, the JSON always), the JSON's
``in_progress`` only when there is one; the wait ending at READY (0) or FROZEN (4), at its timeout
with the verdict's code and a line on stderr, one screen or one JSON document, the live line only
on a terminal; its usage errors (exit 3, as status's every one), and which of the waits holds the terminal. Every time is
test_status's NOW, given to each screen."""

from __future__ import annotations

import dataclasses
import io
import json
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, status_cmd, surface
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.status_cmd import in_progress_items, render, to_json
from dsql_fallback_replicator.errors import ConfigError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.meta import operation

from .runnable_checks import rendered_problems
from .test_status import CACHE, CFG, LABEL, NOTIFIED, NOW, VERIFIED, inputs, report

VERIFIED_CACHE = {**CACHE, "verify": VERIFIED}          # READY's short screen (test_status's layout)

ROLLBACK = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5", session=7,
                                phase="at its questions", since=NOW - timedelta(minutes=3))
LEFT = operation.InProgress("resync", command="admin resync --all", by="carol", pid=99, host="ip-10-0-1-5",
                            session=8, phase="reloading", since=NOW - timedelta(hours=1), stale=True)


def with_entries(*entries: operation.InProgress, cfg: Any = NOTIFIED, now: Any = NOW, **kwargs: Any) -> Any:
    found = dataclasses.replace(inputs(**{"cache": VERIFIED_CACHE, **kwargs}), in_progress=list(entries))
    return status_cmd.assemble(cfg, found, config_label=LABEL, now=now)


# --------------------------------------------------------------------------- in progress (D8)


def test_a_command_in_progress_and_one_left_over_show_under_the_verdict() -> None:
    text = render(with_entries(ROLLBACK, LEFT))
    assert text.splitlines() == [
        "READY  replication is current (lag 1.8s): safe to roll back",
        # What it refuses until it ends, under a verdict that offers it (batch B's review, B-UX-1).
        "  · in progress  dfr rollback by alice since 14:29 UTC, at its questions; a",
        "                 rollback, resync or teardown is refused until it ends",
        # Reloading changes tables (B-UX-9): it may have changed something.
        "  ! left over    dfr admin resync by carol (13:32 UTC) ended without",
        "                 finishing; it was reloading and may have changed something",
        "                 (this screen shows what is left)",
        "More: dfr status --verbose"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # None: the screen as before.
    assert render(with_entries()).splitlines() == [
        "READY  replication is current (lag 1.8s): safe to roll back", "More: dfr status --verbose"]


def test_a_row_left_over_shows_for_a_day_and_stays_in_the_json() -> None:
    later = LEFT.since + operation.LEFT_OVER          # type: ignore[operator]
    found = with_entries(LEFT, now=later)
    assert "left over" not in render(found)
    assert to_json(found)["in_progress"] == [LEFT.as_json()] and to_json(found)["in_progress"][0]["stale"] is True
    assert in_progress_items(found.doc, later - timedelta(seconds=1)) == [
        ("!", "left over", LEFT.text(later - timedelta(seconds=1)))]


def test_the_json_has_in_progress_only_when_there_is_one() -> None:
    document = to_json(with_entries(ROLLBACK))
    assert document["in_progress"] == [{"kind": "rollback", "command": "rollback", "by": "alice",
                                         "since": ROLLBACK.since.isoformat(),   # type: ignore[union-attr]
                                         "phase": "at its questions", "pid": 4242, "host": "ip-10-0-1-5",
                                         "stale": False}]
    assert "in_progress" not in to_json(with_entries())
    # What dfr's screen reads back from it is the same entry.
    assert operation.entries(json.loads(json.dumps(document))["in_progress"])[0].text(NOW) == ROLLBACK.text(NOW)


def test_verbose_has_a_row_for_each() -> None:
    text = render(with_entries(ROLLBACK, LEFT), verbose=True)
    lines = text.splitlines()
    at = lines.index("  In progress         dfr rollback by alice since 14:29 UTC, at its")
    assert lines[at:at + 6] == [
        "  In progress         dfr rollback by alice since 14:29 UTC, at its",
        "                      questions; a rollback, resync or teardown is refused",
        "                      until it ends",
        "  Left over           dfr admin resync by carol (13:32 UTC) ended without",
        "                      finishing; it was reloading and may have changed",
        "                      something (this screen shows what is left)"]
    assert rendered_problems(text, strict_width=True, tolerate=()) == []


def test_a_resync_the_resync_row_shows_running_is_not_said_twice() -> None:
    running = operation.InProgress("resync", command="admin resync", by="carol", session=8, phase="reloading",
                                   since=NOW - timedelta(minutes=1))
    doc = {"in_progress": [running.as_json()], "resync": {"running": True}}
    assert in_progress_items(doc, NOW) == []
    assert in_progress_items({**doc, "resync": {"running": False}}, NOW) == [
        ("·", "in progress", "dfr admin resync by carol since 14:31 UTC, reloading; a resync is refused until it "
                             "ends")]
    # One whose details are not written yet: the lock alone.
    pending = operation.InProgress("teardown", session=9, written=False)
    assert in_progress_items({"in_progress": [pending.as_json()]}, NOW) == [
        ("·", "in progress", "dfr teardown (its details are not written yet); a rollback, resync or teardown is "
                             "refused until it ends")]


def test_a_reason_and_a_command_in_progress_share_the_label_column() -> None:
    lines = render(with_entries(ROLLBACK, holds=3)).splitlines()
    assert lines[1].startswith("  ! holds        3 records wait on a UNIQUE conflict")
    assert "  · in progress  dfr rollback by alice since 14:29 UTC, at its questions; a" in lines[2:]
    assert lines[-1] == "More: dfr status --verbose"


# --------------------------------------------------------------------------- status --wait (D13)


class Ticks:
    """The wait's clock, which its ``sleep`` alone moves on."""

    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def degraded() -> Any:
    return report(holds=3, cfg=NOTIFIED)


def ready() -> Any:
    return report(cfg=NOTIFIED)


def wait(monkeypatch: pytest.MonkeyPatch, looks: list[Any], *, timeout: float = 1800.0, as_json: bool = False,
         err: Any = None) -> tuple[int, str, str, Ticks]:
    """``status --wait``: each look the next of ``looks`` (an exception raised), the last again."""
    seen = list(looks)

    def once(*args: Any, **kwargs: Any) -> Any:
        found = seen.pop(0) if len(seen) > 1 else seen[0]
        if isinstance(found, BaseException):
            raise found
        return found

    monkeypatch.setattr(status_cmd, "_once", once)
    monkeypatch.setenv("TERM", "xterm")
    out, err = io.StringIO(), err if err is not None else io.StringIO()
    ticks = Ticks()
    code = status_cmd.run_status(CFG, SimpleNamespace(), config_label=LABEL, out=out,  # type: ignore[arg-type]
                                 as_json=as_json, wait=timeout, err=err, sleep=ticks.sleep, ticks=ticks,
                                 now=lambda: NOW)
    return code, out.getvalue(), err.getvalue(), ticks


def test_the_wait_ends_at_ready_with_one_screen(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, err, ticks = wait(monkeypatch, [degraded(), degraded(), ready()])
    assert code == 0 and ticks.slept == [10.0, 10.0] and err == ""
    assert out == render(ready()) + "\n" and out.count("READY  ") == 1 and "DEGRADED" not in out


def test_frozen_ends_the_wait_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    frozen = report(frozen=True, cfg=NOTIFIED)
    code, out, err, ticks = wait(monkeypatch, [frozen])
    assert code == int(StatusExitCode.FROZEN) == 4 and ticks.slept == [] and err == ""
    assert out.startswith("FROZEN")


def test_the_timeout_ends_on_the_last_verdict_with_its_code_and_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, err, ticks = wait(monkeypatch, [degraded()], timeout=30.0)
    assert code == degraded().exit_code == int(StatusExitCode.DEGRADED) and ticks.slept == [10.0, 10.0, 10.0]
    assert out == render(degraded()) + "\n"
    assert err == "not READY after 30s: the wait ended (DEGRADED)\n"


def test_the_json_is_one_document(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _, _ = wait(monkeypatch, [degraded(), ready()], as_json=True)
    document = json.loads(out)
    assert code == 0 and document["verdict"] == "READY"
    code, out, err, _ = wait(monkeypatch, [degraded()], timeout=10.0, as_json=True)
    assert json.loads(out)["verdict"] == "DEGRADED" and err.endswith("the wait ended (DEGRADED)\n")


def test_a_verdict_no_wait_heals_ends_the_wait_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch B's review, B-UX-8: a failed resync or run stopped after a fatal error does not change
    unless a person acts. The wait ends at its first look with the verdict's code, its screen
    (with its next:) and a line on stderr; a reason that may heal keeps it going, and run down
    without the sentinel is waited for (systemd may start it again)."""
    from . import test_status_reloads as reloads

    failed = reloads.report(reloads={"trust": reloads.trust(), "resync": reloads.resync(unfinished=reloads.INTERRUPTED)})
    assert status_cmd.needs_action(failed) == ("resync_unfinished",)
    code, out, err, ticks = wait(monkeypatch, [failed, ready()])
    assert code == failed.exit_code == int(StatusExitCode.BROKEN) and ticks.slept == []
    assert out == render(failed) + "\n" and "    dfr admin resync --tables app.orders\n" in out
    assert err == "not READY: the wait ended, BROKEN does not heal by waiting (resync_unfinished)\n"
    stopped = report(sentinel=True, alive=False, holds=3, cfg=NOTIFIED)
    assert status_cmd.needs_action(stopped) == ("sentinel",)
    code, _, err, ticks = wait(monkeypatch, [stopped, ready()], as_json=True)
    assert code == 2 and ticks.slept == [] and err.endswith("(sentinel)\n")
    for heals in (degraded(), report(alive=False, cfg=NOTIFIED)):
        assert status_cmd.needs_action(heals) == ()
        code, _, err, ticks = wait(monkeypatch, [heals, ready()])
        assert code == 0 and ticks.slept == [10.0] and err == ""


def test_a_target_that_does_not_answer_is_waited_for(monkeypatch: pytest.MonkeyPatch) -> None:
    code, out, _, ticks = wait(monkeypatch, [TargetUnavailable("the target does not answer"), ready()])
    assert code == 0 and ticks.slept == [10.0] and out.startswith("READY")


def test_the_live_line_is_the_terminal_s_only(monkeypatch: pytest.MonkeyPatch) -> None:
    err = Terminal()
    code, out, said, _ = wait(monkeypatch, [degraded(), ready()], err=err)
    assert code == 0 and "waiting for READY: " in said and " of 30m · Ctrl-C stops" in said
    assert "waiting for READY" not in out
    code, _, said, _ = wait(monkeypatch, [degraded(), ready()])
    assert code == 0 and said == ""                     # not a terminal: nothing on stderr


@pytest.mark.parametrize("words,what", [
    (("--wait", "--watch"), "--wait and --watch do not go together"),
    (("--timeout", "5m"), "--timeout applies to status --wait only"),
    (("--wait", "--tables"), "--wait does not apply to status --tables")])
def test_its_usage_errors_are_status_s_3(words: tuple[str, ...], what: str) -> None:
    """Status's usage errors exit 3, its parser's too: 2 is BROKEN's code (21-7)."""
    with pytest.raises(ConfigError) as caught:
        commands.cmd_status(parse_args([LABEL, "status", *words]))
    assert caught.value.exit_code == int(StatusExitCode.UNAVAILABLE) == 3 and caught.value.what == what


@pytest.mark.parametrize("value", ["5s", "25h"])
def test_the_timeout_s_bounds(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args([LABEL, "status", "--wait", "--timeout", value])
    assert caught.value.code == 3 and "must be from 10s to 24h" in capsys.readouterr().err


def test_only_the_rollback_s_wait_holds_the_terminal() -> None:
    """status --wait ends by itself: a block may go on after it; rollback --wait asks after it."""
    assert not surface.holds_terminal(["status", "--wait"])
    assert not surface.holds_terminal(["status", "--wait", "--timeout", "2h"])
    assert surface.holds_terminal(["status", "--watch"])
    assert surface.holds_terminal(["rollback", "--wait", "5m"])
