# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What ``main`` does around a handler (S2, S36): the read-only mode on for a read-only command
(seen from its threads too), off for one that changes something; the activity line for every
command but ``dfr logs --activity``; the screen kept for the verbose log only for a command that
changes something, never a shell's, run's own or a read-only one's."""

from __future__ import annotations

import argparse
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, readonly, version
from dsql_fallback_replicator.cli import commands
from dsql_fallback_replicator.cli.main import main

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


@pytest.fixture(autouse=True)
def wrapper(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("DFR_NO_PROMPT", "1")
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    yield
    readonly.leave()


@pytest.fixture
def written(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The activity log's lines, kept here instead of the file; the verbose log on."""
    lines: list[str] = []
    monkeypatch.setattr(activity, "write", lambda text, **kwargs: lines.append(text) or True)
    monkeypatch.setattr(activity, "current", activity.Settings(path="/nowhere/activity.log", verbose=True))
    return lines


def _handler(monkeypatch: pytest.MonkeyPatch, name: str, seen: list[Any], *, prints: str = "") -> None:
    def handler(args: argparse.Namespace) -> int:
        here: dict[str, Optional[str]] = {"main": readonly.active()}
        thread = threading.Thread(target=lambda: here.__setitem__("thread", readonly.active()))
        thread.start()
        thread.join()
        with ThreadPoolExecutor(max_workers=1) as pool:
            here["executor"] = pool.submit(readonly.active).result()
        seen.append(here)
        if prints:
            print(prints)
        return 0

    monkeypatch.setattr(commands, name, handler)


@pytest.mark.parametrize(("words", "handler", "mode"), [
    (["status"], "cmd_status", "status"), (["status", "--tables"], "cmd_status", "status"),
    (["tables"], "cmd_status", "status"), (["check"], "cmd_check", "check"),
    (["config"], "cmd_config", "config"), (["config", "target.host"], "cmd_config", "config"),
    (["logs", "--activity"], "cmd_logs", "logs"), (["admin", "dlq"], "cmd_dlq_list", "admin dlq"),
    (["admin", "transactions"], "cmd_transactions_show", "admin transactions"),
    (["admin", "checkpoint"], "cmd_checkpoint_show", "admin checkpoint"),
    (["admin", "mapping", "export"], "cmd_mapping_export", "admin mapping export"),
    (["setup", "clone"], "cmd_setup", "setup"), (["run", "--check", "--json"], "cmd_run", "run --check"),
    (["run", "--dry-run"], "cmd_run", "run --dry-run"), (["verify", "--tables", "a.t", "--pk", "1"], "cmd_verify",
                                                         "verify"),
    (["configure", "--example"], "cmd_configure", "configure"), (["shell", "target"], "cmd_shell", "shell target"),
    (["shell", "dsql", "-c", "SELECT 1"], "cmd_shell", "shell dsql"), ([], "cmd_next", "alone"),
])
def test_a_read_only_handler_runs_in_the_mode_and_so_do_its_threads(words: list[str], handler: str, mode: str,
                                                                    monkeypatch: pytest.MonkeyPatch,
                                                                    written: list[str]) -> None:
    seen: list[Any] = []
    _handler(monkeypatch, handler, seen)
    assert main([CONFIG, *words]) == 0
    assert seen == [{"main": mode, "thread": mode, "executor": mode}]
    assert readonly.active() is None            # left after it
    if words[:1] == ["logs"]:
        assert written == []                                # reading the log never grows it
    else:
        assert len(written) == 1 and "\n  " not in written[0]   # the line, no screen


@pytest.mark.parametrize(("words", "handler"), [
    (["start"], "cmd_start"), (["restart"], "cmd_start"), (["stop"], "cmd_stop"), (["init"], "cmd_init"),
    (["verify"], "cmd_verify"), (["rollback"], "cmd_rollback"), (["rollback", "--dry-run"], "cmd_rollback"),
    (["rollback", "--json"], "cmd_rollback"), (["config", "set", "a.b=1"], "cmd_config"),
    (["configure"], "cmd_configure"), (["teardown"], "cmd_teardown"), (["shell", "target", "--write"], "cmd_shell"),
    (["shell", "--write", "dsql"], "cmd_shell"), (["admin", "resync", "--all"], "cmd_resync"),
    (["admin", "dlq", "purge", "--all"], "cmd_dlq_purge"), (["admin", "mapping", "refresh"], "cmd_mapping_refresh"),
    (["run"], "cmd_run"), (["run", "--reset-crash-limit"], "cmd_run"),
])
def test_a_handler_that_changes_something_runs_outside_the_mode(words: list[str], handler: str,
                                                                monkeypatch: pytest.MonkeyPatch,
                                                                written: list[str]) -> None:
    seen: list[Any] = []
    _handler(monkeypatch, handler, seen)
    assert main([CONFIG, *words]) == 0
    assert seen == [{"main": None, "thread": None, "executor": None}]


def test_logs_activity_writes_no_line(monkeypatch: pytest.MonkeyPatch, written: list[str]) -> None:
    monkeypatch.setattr(commands, "cmd_logs", lambda args: 0)
    assert main([CONFIG, "logs", "--activity"]) == 0
    assert main([CONFIG, "activity", "--last", "3"]) == 0           # the old name too
    assert written == []
    monkeypatch.setattr(commands, "cmd_status", lambda args: 0)
    assert main([CONFIG, "status"]) == 0
    assert len(written) == 1


def test_only_a_command_that_changes_something_keeps_its_screen(monkeypatch: pytest.MonkeyPatch,
                                                                written: list[str]) -> None:
    seen: list[Any] = []
    for name in ("cmd_status", "cmd_verify", "cmd_init", "cmd_shell", "cmd_run"):
        _handler(monkeypatch, name, seen, prints=f"screen of {name}")
    for words in (["status"], ["verify", "--tables", "a.t", "--pk", "1", "--show-values"], ["run", "--check"],
                  ["run", "--dry-run"]):
        assert main([CONFIG, *words]) == 0
    assert all("screen of" not in line for line in written), written        # read-only: never
    written.clear()
    assert main([CONFIG, "init"]) == 0
    assert len(written) == 1 and "screen of cmd_init" in written[0]
    written.clear()
    for words in (["shell", "target", "--write"], ["run"]):
        assert main([CONFIG, *words]) == 0
    assert all("screen of" not in line for line in written), written        # a shell's, run's own: never
    written.clear()
    assert main([CONFIG, "run", "--reset-crash-limit"]) == 0
    assert "screen of cmd_run" in written[0]


def test_the_build_is_read_before_the_mode(monkeypatch: pytest.MonkeyPatch, written: list[str]) -> None:
    """A JSON header reads the build, which runs git in a source checkout: read before the mode
    (cached), the hook never sees it (O2 A1)."""
    modes: list[Optional[str]] = []
    monkeypatch.setattr(version, "build", lambda: modes.append(readonly.active()) or version._unknown())
    monkeypatch.setattr(commands, "cmd_status", lambda args: 0)
    assert main([CONFIG, "status", "--json"]) == 0
    assert modes == [None]


def test_a_refusal_ends_with_one_note(monkeypatch: pytest.MonkeyPatch, written: list[str],
                                      capsys: pytest.CaptureFixture[str], crash_directory: Path) -> None:
    """One note, its crash file and the step to report it (STYLE rule 32; batch B's review, B-C6):
    the exit code stays the command's."""
    def handler(args: argparse.Namespace) -> int:
        readonly.record("open /etc/x for writing")
        return 0

    monkeypatch.setattr(commands, "cmd_status", handler)
    assert main([CONFIG, "status"]) == 0
    err = capsys.readouterr().err
    [path] = list(crash_directory.iterdir())
    assert path.name.endswith("-status.txt")
    assert err == ("note: dfr status is read-only and refused a write (open /etc/x for writing);\n  nothing was "
                   f"changed; a bug in dfr\n  trace: {path}\nnext: attach the trace file and what this prints to a "
                   "GitHub issue:\n    dfr --version --verbose\n")


def test_root_verbose_and_json_are_dfr_alones(monkeypatch: pytest.MonkeyPatch, written: list[str],
                                              capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator.cli import next_cmd

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(next_cmd, "run_next", lambda **kwargs: calls.append(kwargs) or 0)
    assert main([CONFIG]) == 0
    assert main([CONFIG, "--verbose"]) == 0
    assert main([CONFIG, "--json"]) == 0
    assert [(c["verbose"], c["as_json"], c["service"], c["config_path"]) for c in calls] == [
        (False, False, True, CONFIG), (True, False, True, CONFIG), (False, True, True, CONFIG)]
    assert main(["/home/u/rehearsal.yaml"]) == 0
    assert calls[-1]["service"] is False
    for words, says in ((["--verbose", "status"], "--verbose goes after the command: dfr status --verbose"),
                        (["--json", "check"], "--json goes after the command: dfr check --json")):
        with pytest.raises(SystemExit) as caught:
            main([CONFIG, *words])
        assert caught.value.code in (2, 3)          # status's usage errors are 3 (F97)
        assert says in capsys.readouterr().err
