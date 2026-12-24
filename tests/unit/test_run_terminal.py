# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr run in a terminal (S37), its --check note (S40) and --reset-crash-limit's question (S5, S30).

A rehearsal's foreground run writes to a target: in a terminal (no INVOCATION_ID) it shows its
start judgement and asks ``Type yes to start replication in the foreground``; Enter starts
nothing and takes no lease. A judgement that says no is printed with run --check's code, and
nothing is asked. Under systemd (INVOCATION_ID) it asks nothing.
"""

from __future__ import annotations

import io
import json
import signal
import threading
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, prompt, run_cmd, surface
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import lease

from .runnable_checks import rendered_problems
from .test_fatal_exit import services, start_checks_pass

TAKEN = RuntimeError("the lease was taken: replication would start here")


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


class Keyboard(Terminal):
    def __init__(self, typed: str, screen: io.StringIO) -> None:
        super().__init__(typed)
        self.screen = screen

    def readline(self, size: Any = -1) -> str:  # type: ignore[override]
        line = super().readline()
        self.screen.write(line)
        return line


@pytest.fixture
def cfg(minimal: dict[str, Any]) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({**minimal, "policy": {"crash_loop_limit": 3}})


def foreground(cfg: ReplicatorConfig, tmp_path: Path, gate: Gate) -> tuple[Any, str]:
    log = io.StringIO()
    try:
        code: Any = run_cmd.run_replicator(cfg, services(tmp_path), stop=threading.Event(),
                                           log=configure_logging("INFO", log), gate=gate)
    except BaseException as exc:  # noqa: BLE001 - the test looks at what run raised
        code = exc
    return code, log.getvalue()


def test_run_in_a_terminal_shows_its_judgement_and_asks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                        cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=TAKEN)
    screen = Terminal()
    code, _ = foreground(cfg, tmp_path, Gate("ask", Keyboard("yes\n", screen), screen))
    assert code is TAKEN                   # the word typed: run goes on to the lease
    lines = screen.getvalue().splitlines()
    # CRIT-13 (the 2026-12-07 output review): the verdict says replication, once; what reads and
    # writes is the replicator.
    assert lines[0].startswith("replication would start: the replicator reads from its checkpoints and")
    assert lines[-1] == "Type yes to start replication in the foreground (Enter cancels): yes"
    assert all(len(line) <= 76 or " " not in line.strip() for line in lines)


def test_enter_starts_nothing_and_takes_no_lease(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                 cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=TAKEN)
    screen = Terminal()
    code, log = foreground(cfg, tmp_path, Gate("ask", Keyboard("\n", screen), screen))
    assert code == ExitCode.OK
    assert screen.getvalue().endswith("(Enter cancels): \ncancelled: nothing changed (got an empty line, not yes)\n"
                                      "\nnext: [host] to go ahead after all, run it again:\n    dfr run\n")
    assert "replicator started" not in log and "fatal" not in log
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0


def test_a_judgement_that_says_no_is_printed_and_asks_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                              cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, identity=False, error=TAKEN)
    screen = Terminal()
    code, _ = foreground(cfg, tmp_path, Gate("ask", Keyboard("yes\n", screen), screen))
    assert code == 1                       # run --check's code: a check says no
    text = screen.getvalue()
    assert text.startswith("replication would not start: 1 item blocks it\n")
    assert "Type" not in text and "  ✗ stream identity" in text
    assert "[stream_identity]" not in text                 # the [code] is --verbose's and the record's
    assert rendered_problems(text) == []
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0


def test_yes_and_systemd_ask_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=TAKEN)
    screen = Terminal()
    code, _ = foreground(cfg, tmp_path, Gate("go", Terminal(""), screen))
    assert code is TAKEN and screen.getvalue() == ""


def test_with_invocation_id_run_is_the_machines_and_asks_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(prompt, "interactive", lambda *args, **kwargs: True)
    args = parse_args(["c.yaml", "run"])
    monkeypatch.setenv("INVOCATION_ID", "0123abcd")
    assert surface.classify(args, interactive=True) == "machine"
    assert commands._run_gate(args).mode == "go"
    monkeypatch.delenv("INVOCATION_ID")
    assert surface.classify(args, interactive=True) == "write"
    assert commands._run_gate(args).mode == "ask"
    assert commands._run_gate(parse_args(["c.yaml", "run", "--yes"])).mode == "go"


def test_the_lease_is_not_taken_before_the_word(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg)
    taken: list[bool] = []

    def acquire(*args: Any, **kwargs: Any) -> Any:
        taken.append(True)
        raise TAKEN

    monkeypatch.setattr(lease, "acquire", acquire)
    screen = Terminal()
    foreground(cfg, tmp_path, Gate("ask", Keyboard("no\n", screen), screen))
    assert taken == []


class CtrlC(Terminal):
    """Ctrl-C at the question: run's own SIGINT handler (a graceful stop) is not the one asked."""

    def __init__(self, screen: io.StringIO) -> None:
        super().__init__("")
        self.screen = screen
        self.handler: Any = None

    def readline(self, size: Any = -1) -> str:  # type: ignore[override]
        self.handler = signal.getsignal(signal.SIGINT)
        raise KeyboardInterrupt


def test_ctrl_c_at_the_question_starts_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                               cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=TAKEN)
    screen = Terminal()
    stop = threading.Event()
    keyboard = CtrlC(screen)
    with run_cmd.stop_on_signals(stop):
        code = run_cmd.run_replicator(cfg, services(tmp_path), stop=stop, log=configure_logging("INFO", io.StringIO()),
                                      gate=Gate("ask", keyboard, screen))
        assert signal.getsignal(signal.SIGINT) is not signal.default_int_handler   # run's own again
    assert code == ExitCode.OK and keyboard.handler is signal.default_int_handler
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0


def test_a_stop_asked_for_while_the_question_waits_starts_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                  cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=TAKEN)
    screen = Terminal()
    stop = threading.Event()

    class Stopped(Keyboard):
        def readline(self, size: Any = -1) -> str:  # type: ignore[override]
            stop.set()                      # SIGTERM while it waits
            return super().readline()

    code = run_cmd.run_replicator(cfg, services(tmp_path), stop=stop, log=configure_logging("INFO", io.StringIO()),
                                  gate=Gate("ask", Stopped("yes\n", screen), screen))
    assert code == ExitCode.OK              # not TAKEN: the lease was not taken


# --------------------------------------------------------------------------- run --check's note (S40)


def test_run_check_typed_by_a_person_names_dfr_check() -> None:
    err = Terminal()
    run_cmd.check_note(as_json=False, err=err)
    assert err.getvalue() == "note: dfr check runs this and init's checks\n"
    for as_json, stream in ((True, Terminal()), (False, io.StringIO())):
        run_cmd.check_note(as_json=as_json, err=stream)
        assert stream.getvalue() == ""


# --------------------------------------------------------------------------- --reset-crash-limit (S5)


def _stopped(cfg: ReplicatorConfig, tmp_path: Path) -> Any:
    sentinel = services(tmp_path).sentinel(cfg)
    for _ in range(sentinel.limit):
        sentinel.record_fatal("ReplicatorError: boom")
    return sentinel


def test_reset_crash_limit_shows_the_stop_and_asks(tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """The 2026-12-18 skeleton (no spec screen: the conventions'): a preview of what it removes,
    the question with ``(Enter cancels)``; a cancel is its line alone (dfr run --reset-crash-limit
    is an old name, S30: no screen prints it); done, line 1 says what it did and next: the start
    (clearing does not start run)."""
    sentinel = _stopped(cfg, tmp_path)
    screen = Terminal()
    code = run_cmd.reset_crash_limit(cfg, services(tmp_path), gate=Gate("ask", Keyboard("\n", screen), screen))
    assert code == ExitCode.OK and sentinel.sentinel_path.exists()
    shown = screen.getvalue()
    assert shown.startswith("would clear the restart stop:\n  remove"), shown
    assert f"{sentinel.sentinel_path}: systemd may start the replicator again; dfr start starts it" in " ".join(shown.split())
    assert shown.endswith("\n\nType yes to clear the restart stop (Enter cancels): \n"
                          "cancelled: nothing changed (got an empty line, not yes)\n"), shown
    assert "dfr run --reset-crash-limit" not in shown and rendered_problems(shown, strict_width=True) == []
    assert "3 consecutive fatal exits" not in shown             # the stop's line is the record's
    screen = Terminal()
    code = run_cmd.reset_crash_limit(cfg, services(tmp_path), gate=Gate("ask", Keyboard("yes\n", screen), screen))
    assert code == ExitCode.OK and not sentinel.sentinel_path.exists()
    assert screen.getvalue().endswith("(Enter cancels): yes\n"
                                      "done: the restart stop is cleared\n"
                                      "\nnext: [host] start replication again:\n    dfr start\n"), screen.getvalue()


def test_reset_crash_limit_without_a_terminal_previews_and_exits_2(tmp_path: Path, cfg: ReplicatorConfig) -> None:
    sentinel = _stopped(cfg, tmp_path)
    out = io.StringIO()
    code = run_cmd.reset_crash_limit(cfg, services(tmp_path), gate=Gate("preview", io.StringIO(""), out))
    assert code == ExitCode.CONFIG_ERROR and sentinel.sentinel_path.exists()
    # The 2026-12-18 redesign: line 1 says why nothing changed; the rows follow it, with no second
    # line naming the command.
    lines = out.getvalue().splitlines()
    assert lines[0] == "dry run: nothing changed (no terminal to ask in)" and lines[1].startswith("  remove"), lines
    assert f"{sentinel.sentinel_path}: systemd may start the replicator again; dfr start starts it" in " ".join(
        out.getvalue().split())
    assert not any(line.startswith("run --reset-crash-limit") for line in lines), lines
    # Not the old form with its flag (it is an old name, S30): the start clears the stop itself; no
    # reassurance in the label.
    assert out.getvalue().endswith("\n\nnext: [host] a start clears the stop itself, then starts replication:\n"
                                   "    dfr start\n"), out.getvalue()
    assert rendered_problems(out.getvalue(), strict_width=True) == []
    out = io.StringIO()
    assert run_cmd.reset_crash_limit(cfg, services(tmp_path), gate=Gate("go", io.StringIO(""), out)) == 0
    assert not sentinel.sentinel_path.exists()


def test_reset_crash_limit_without_a_sentinel_has_nothing_to_clear(tmp_path: Path, cfg: ReplicatorConfig) -> None:
    out = io.StringIO()
    assert run_cmd.reset_crash_limit(cfg, services(tmp_path), gate=Gate("preview", io.StringIO(""), out)) == 0
    assert out.getvalue() == "nothing to do: no restart stop is set\n"


def test_the_documents_of_run_check_are_unchanged() -> None:
    """dfr start reads run --check's document back; the note goes to stderr only."""
    err = Terminal()
    run_cmd.check_note(as_json=True, err=err)
    assert err.getvalue() == "" and json.dumps({}) == "{}"
