# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Two items the wave 2 reviews left open.

1. rollback: a target the server cannot name (identity "unknown", ``target_unsure``) is a failed
   check. The check is there to stop a rollback into the wrong database, so ``--apply`` refuses
   without ``--force``; ``--force`` (in a terminal: typing ``force``) accepts it. Another cluster
   (``target_changed``) still refuses even with ``--force``.
2. init: the first init's migration question is asked only in a terminal (stdin and stdout,
   ``DFR_NO_PROMPT`` unset; ``prompt.interactive``), through ``prompt.preview_then_ask``, and only
   the word ``yes`` confirms it (D35). Without a terminal nothing is asked: the first init fails
   with the command that has ``--confirm-migration-complete``.
"""

from __future__ import annotations

import io
import json
import sys
import types
from functools import partial
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, init_cmd, prompt
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.exit_codes import ExitCode

from .runnable_checks import rendered_problems
from .test_cutback_output import Scenario, cutback
from .test_init_frozen import Target, harness, lines
from .test_rollback_terminal import FORCE, REASON, ROLLBACK, terminal

HOST = "app-fallback.cluster-c0ffee0c0ffe.ap-northeast-2.rds.amazonaws.com"


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


# --------------------------------------------------------------------------- 1. rollback, target "unknown"


def test_a_target_the_server_cannot_name_fails_the_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a terminal: the dry run's exit code is 1; it is recorded and asks nothing, so it
    names no command with its confirmation (S44, S4)."""
    code, text = cutback(monkeypatch, Scenario(target="unknown"))
    assert code == ExitCode.RUNTIME_ERROR
    # G10: the row and its step; no [code] on the default screen, the remedy in --json and the log.
    assert text == ("dry run: a rollback now would be refused (1 check fails)\n"
                    "  ✗ cannot tell whether target.host is the cluster the first init recorded\n"
                    "\n"
                    "next: [host] see where target.host points:\n"
                    "    dfr config target.host\n")
    assert "--apply" not in text and "--force" not in text
    _, raw = cutback(monkeypatch, Scenario(target="unknown"), as_json=True)
    [target] = [i for i in json.loads(raw)["items"] if i["label"] == "target"]
    assert target["code"] == "target_unsure" and "accept it with --force" in target["note"]


def test_a_target_the_server_cannot_name_blocks_apply_without_force(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario(target="unknown")
    code, raw = cutback(monkeypatch, s, "apply", as_json=True)
    document = json.loads(raw)
    assert code == ExitCode.RUNTIME_ERROR and s.freezes == 0
    assert document["refused"] and not document["would_apply"]
    assert document["target_identity"]["state"] == "unknown"
    assert [b["label"] for b in document["blockers"]] == ["target"]
    s = Scenario(target="unknown")
    code, text = cutback(monkeypatch, s, "apply")
    assert code == ExitCode.RUNTIME_ERROR and s.freezes == 0
    assert text.startswith("refused: 1 check fails, and --force was not given\n"
                           "  ✗ cannot tell whether target.host is the cluster the first init recorded\n")


def test_force_accepts_a_target_the_server_cannot_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """The done screen says what force accepted and, in words, to check where target.host points
    before the application writes (G10-06, G10-08); the full rendering keeps the item, accepted,
    with the command that shows it."""
    s = Scenario(target="unknown")
    code, text = cutback(monkeypatch, s, "apply", force=True, reason="DSQL incident INC-1")
    assert code == ExitCode.OK and s.freezes == 1
    assert text.startswith("done: db is the application's database now\n"
                           "  ✗ accepted with force: an unconfirmed target.host\n")
    assert "  ! before the application writes, check where target.host points\n" in text
    _, text = cutback(monkeypatch, Scenario(target="unknown"), "apply", force=True, reason="DSQL incident INC-1",
                      verbose=True)
    flat = " ".join(text.split())
    assert "(accepted with --force) [target_unsure] → check where target.host points before the application " \
           "writes to it: dfr config target.host" in flat
    assert "if it is the clone" not in flat                 # nothing to accept any more


def test_another_cluster_still_refuses_with_force(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario(target="other")
    code, _ = cutback(monkeypatch, s, "apply", force=True, reason="DSQL incident INC-1")
    assert code == ExitCode.CONFIG_ERROR and s.freezes == 0


def test_in_a_terminal_typing_force_accepts_a_target_the_server_cannot_name(monkeypatch: pytest.MonkeyPatch) -> None:
    s = Scenario(target="unknown")
    code, text = terminal(monkeypatch, s, "DSQL incident INC-1\nforce\n")
    assert code == ExitCode.OK and s.freezes == 1, text
    first, after = text.split(REASON + FORCE, 1)
    assert first.endswith("  ✗ cannot tell whether target.host is the cluster the first init recorded\n\n")
    assert "[target_unsure]" not in first and ROLLBACK not in text
    assert after.startswith("done: db is the application's database now\n")


@pytest.mark.parametrize("answer", ["", "yes", "Force", "y"])
def test_in_a_terminal_not_typing_force_changes_nothing(monkeypatch: pytest.MonkeyPatch, answer: str) -> None:
    s = Scenario(target="unknown")
    code, text = terminal(monkeypatch, s, f"DSQL incident INC-1\n{answer}\n")
    assert code == ExitCode.RUNTIME_ERROR and s.freezes == 0                # the dry run's code
    got = f'"{answer}"' if answer else "an empty line"
    assert text.endswith(FORCE + f"cancelled: nothing changed (got {got}, not force)\n"
                         "\nnext: [host] to go ahead after all, run it again:\n    dfr rollback\n")


# --------------------------------------------------------------------------- 2. init, the migration question


@pytest.fixture
def init_calls(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """cmd_init's call of run_init (the configuration and services stand-ins)."""
    from dsql_fallback_replicator import services

    cfg = types.SimpleNamespace(target=types.SimpleNamespace(host=HOST))
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: cfg)
    monkeypatch.setattr(services, "default_services", lambda cfg: object())
    calls: list[dict[str, Any]] = []

    def run_init(cfg: Any, services: Any, **kwargs: Any) -> int:
        calls.append(kwargs)
        return 0

    monkeypatch.setattr(init_cmd, "run_init", run_init)
    return calls


@pytest.mark.parametrize(("stdin_tty", "stdout_tty", "no_prompt", "json_run", "asks"), [
    (True, True, None, False, True),
    (True, True, "0", False, True),
    (True, False, None, False, False),          # stdout piped (dfr init | tee): no question
    (False, True, None, False, False),          # stdin a pipe
    (True, True, "1", False, False),            # DFR_NO_PROMPT=1
    (True, True, None, True, False),            # --json: read by a program
])
def test_init_asks_only_where_prompt_interactive_says(monkeypatch: pytest.MonkeyPatch,
                                                     init_calls: list[dict[str, Any]], stdin_tty: bool,
                                                     stdout_tty: bool, no_prompt: Any, json_run: bool,
                                                     asks: bool) -> None:
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(isatty=lambda: stdin_tty))
    monkeypatch.setattr(sys, "stdout", types.SimpleNamespace(isatty=lambda: stdout_tty, write=lambda s: None,
                                                             flush=lambda: None))
    if no_prompt is None:
        monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    else:
        monkeypatch.setenv(prompt.NO_PROMPT_ENV, no_prompt)
    args = parse_args(["c.yaml", "init", *(["--json"] if json_run else [])])
    assert args.handler(args) == 0
    [kwargs] = init_calls
    ask = kwargs["options"].ask_migration_complete
    assert (ask is commands.ask_migration_complete) is asks
    if not asks:
        assert ask is None


@pytest.mark.parametrize(("typed", "answer"), [("yes\n", True), (" yes \n", True), ("y\n", False),
                                               ("Yes\n", False), ("no\n", False), ("\n", False), ("", False)])
def test_only_the_word_yes_confirms_the_migration(typed: str, answer: bool) -> None:
    out = Terminal()
    assert commands.ask_migration_complete(HOST, stdin=Terminal(typed), out=out) is answer
    text = out.getvalue()
    assert " ".join(text.split()).startswith(f"Has the migration from Aurora to DSQL finished? (the fallback "
                                             f"target is {HOST})")
    question = "Type yes to confirm that the migration has finished, or press Enter to stop: "
    assert question in text
    assert "[y/N]" not in text and "dry run" not in text and "next:" not in text
    if answer:
        assert text.endswith(question)
    else:
        # The cancel line (the 2026-12-18 redesign, conventions §4) names what was typed.
        assert "cancelled: nothing changed (got " in text and text.rstrip("\n").endswith(", not yes)")
    shown = text.split(question, 1)[0] + question       # the screen until the answer (a fake echoes nothing)
    assert max(len(line) for line in shown.splitlines()) <= 80
    assert rendered_problems(text.split(question, 1)[0]) == []


def test_the_migration_question_asks_through_preview_then_ask(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[Any, Any, dict[str, Any]]] = []

    def preview_then_ask(report: Any, ask: Any, **kwargs: Any) -> str:
        seen.append((report, ask, kwargs))
        return "go"

    monkeypatch.setattr(prompt, "preview_then_ask", preview_then_ask)
    assert commands.ask_migration_complete(HOST, stdin=Terminal(""), out=Terminal()) is True
    [(report, ask, kwargs)] = seen
    assert ask.word == "yes" and ask.question.startswith("Type yes to ")
    assert [c.text for c in ask.with_flag] == ["dfr init --confirm-migration-complete"]
    assert kwargs["yes"] is False and kwargs["interactive"] is True
    assert HOST in report.verdict_line


def test_a_closed_terminal_does_not_confirm_the_migration() -> None:
    class Gone(Terminal):
        def readline(self, *args: Any) -> str:
            raise OSError("input/output error")

    assert commands.ask_migration_complete(HOST, stdin=Gone(), out=Terminal()) is False


def test_the_first_init_in_a_terminal_goes_on_only_after_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Through run_init: yes typed confirms it; anything else, and no terminal at all (no
    callback), fail with the command that has --confirm-migration-complete."""
    init = harness(monkeypatch)
    asked = Terminal()
    code, text = init(Target(triggers=(), consumed=False), verbose=True,
                      ask_migration_complete=partial(commands.ask_migration_complete, stdin=Terminal("yes\n"),
                                                     out=asked))
    assert code == ExitCode.OK, text
    assert "✓ migration complete (confirmed)" in lines(text)
    assert "db.cluster-x.ap-northeast-2.rds.amazonaws.com" in " ".join(asked.getvalue().split())
    for callback in (partial(commands.ask_migration_complete, stdin=Terminal("y\n"), out=Terminal()), None):
        # The item stays, and init refuses: the [code] is in the full rendering only (--verbose
        # and the record, the 2026-12-18 redesign).
        code, text = init(Target(triggers=(), consumed=False), verbose=True, ask_migration_complete=callback)
        assert code == ExitCode.RUNTIME_ERROR
        assert "✗ migration not confirmed complete [migration_not_confirmed]" in lines(text), text
        assert "    dfr init --confirm-migration-complete\n" in text
        code, text = init(Target(triggers=(), consumed=False), ask_migration_complete=callback)
        assert code == ExitCode.RUNTIME_ERROR
        assert "✗ migration not confirmed complete" in lines(text) and "[migration_not_confirmed]" not in text, text
        assert "    dfr init --confirm-migration-complete\n" in text
