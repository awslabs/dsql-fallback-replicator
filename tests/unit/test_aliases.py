# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The old names keep working (S7, §2.4): each parses to its new form and prints one line on
stderr that names it; stdout, a JSON document included, is what the new form prints. A bare noun
(``dfr admin dlq``, ``dfr config``) gets its listing without a notice: it is no old name. ``dfr
rollback --drill`` is gone with no alias (S44): a usage error naming the dry run."""

from __future__ import annotations

import argparse

import json
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, main as cli_main, surface
from dsql_fallback_replicator.cli.main import main, parse_args
from dsql_fallback_replicator.exit_codes import ExitCode

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


@pytest.fixture(autouse=True)
def wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("DFR_ACTIVITY", "off")


def _parsed(words: list[str]) -> argparse.Namespace:
    return parse_args([CONFIG, *words])


# Typed -> (the handler, the namespace's values that matter, the notice).
CASES: list[tuple[list[str], str, dict[str, Any], str | None]] = [
    (["tables"], "cmd_status", {"tables": "", "verbose": False}, "note: dfr tables is now dfr status --tables"),
    (["tables", "--all"], "cmd_status", {"tables": "", "verbose": True}, "note: dfr tables is now dfr status --tables"),
    (["tables", "--table", "app.t"], "cmd_status", {"tables": "app.t"}, "note: dfr tables is now dfr status --tables"),
    (["tables", "--json"], "cmd_status", {"tables": "", "as_json": True},
     "note: dfr tables is now dfr status --tables"),
    (["activity"], "cmd_logs", {"activity": True, "lines": None, "output": None},
     "note: dfr activity is now dfr logs --activity"),
    (["activity", "--last", "5", "--output"], "cmd_logs", {"activity": True, "lines": 5, "output": ""},
     "note: dfr activity is now dfr logs --activity"),
    (["password", "set", "DFR_TARGET_PASSWORD"], "cmd_config",
     {"config_action": "set-password", "name": "DFR_TARGET_PASSWORD"},
     "note: dfr password set is now dfr config set-password"),
    (["config", "check"], "cmd_config", {"config_action": "view", "file": None},
     "note: dfr config check is now dfr config"),
    (["config", "check", "--json"], "cmd_config", {"config_action": "view", "as_json": True},
     "note: dfr config check is now dfr config"),
    (["config", "check", "-", "--label", "/home/u/c.yaml"], "cmd_config",
     {"config_action": "view", "file": "-", "label": "/home/u/c.yaml"},
     "note: dfr config check FILE is now dfr config --file FILE"),
    (["config", "check", "candidate.yaml"], "cmd_config", {"config_action": "view", "file": "candidate.yaml"},
     "note: dfr config check FILE is now dfr config --file FILE"),
    (["config", "show"], "cmd_config", {"config_action": "view", "keys": []},
     "note: dfr config show is now dfr config"),
    (["config", "show", "target.host", "--changed"], "cmd_config",
     {"config_action": "view", "keys": ["target.host"], "changed": True}, "note: dfr config show is now dfr config"),
    (["config", "add", "mapping.exclude_tables=app.t"], "cmd_config",
     {"config_action": "set", "assignments": ["mapping.exclude_tables+=app.t"]},
     "note: dfr config add KEY=ITEM is now dfr config set KEY+=ITEM"),
    (["config", "remove", "mapping.exclude_tables=app.t"], "cmd_config",
     {"config_action": "set", "assignments": ["mapping.exclude_tables-=app.t"]},
     "note: dfr config remove KEY=ITEM is now dfr config set KEY-=ITEM"),
    (["config", "unset", "target.host", "baseline.mode"], "cmd_config",
     {"config_action": "set", "assignments": ["target.host=", "baseline.mode="], "if_set": True},
     "note: dfr config unset KEY is now dfr config set KEY="),
    (["disable"], "cmd_stop", {"disable": True}, "note: dfr disable is now dfr stop --disable"),
    (["restart"], "cmd_start", {"force": False},
     "note: dfr restart is now dfr start (it restarts replication if it is on)"),
    (["admin", "dlq", "list", "--limit", "5"], "cmd_dlq_list", {"limit": 5},
     "note: dfr admin dlq list is now dfr admin dlq"),
    (["admin", "checkpoint", "show"], "cmd_checkpoint_show", {},
     "note: dfr admin checkpoint show is now dfr admin checkpoint"),
    (["admin", "transactions", "show", "--status", "open"], "cmd_transactions_show", {"statuses": ["open"]},
     "note: dfr admin transactions show is now dfr admin transactions"),
    (["run", "--reset-crash-limit"], "cmd_run", {"reset_crash_limit": True},
     "note: dfr start clears the restart stop itself now"),
    # The preparation's form before the 2026-12-07 hands-on test; dfr setup alone is no old name.
    (["setup", "aws"], "cmd_setup", {"form": "prepare"}, "note: dfr setup aws is now dfr setup prepare"),
    (["setup"], "cmd_setup", {"form": "prepare"}, None),
    (["setup", "prepare"], "cmd_setup", {"form": "prepare"}, None),
    # setup tools, the tools-only block's words (benchmark rank 15): a machine's alias of --tools-only
    # before batch C, a form of its own since (rank 7 (a)); cmd_setup reads it as --tools-only.
    (["setup", "tools", "--packed"], "cmd_setup", {"form": "tools", "tools_only": False, "packed": True}, None),
    (["setup", "tools"], "cmd_setup", {"form": "tools", "tools_only": False, "packed": False}, None),
    (["setup", "--tools-only", "--packed"], "cmd_setup", {"form": "prepare", "tools_only": True, "packed": True},
     None),
    (["service", "start"], "cmd_start", {}, None),
    (["service", "restart"], "cmd_start", {}, None),
    (["service", "stop"], "cmd_stop", {"disable": False}, None),
    (["service", "disable"], "cmd_stop", {"disable": True}, None),
    # Bare nouns: their hidden listing, no notice.
    (["admin", "dlq"], "cmd_dlq_list", {"admin_action": "list"}, None),
    (["admin", "dlq", "--json", "--raw"], "cmd_dlq_list", {"as_json": True, "raw": True}, None),
    (["admin", "checkpoint"], "cmd_checkpoint_show", {"admin_action": "show"}, None),
    (["admin", "transactions"], "cmd_transactions_show", {"admin_action": "show"}, None),
    (["config"], "cmd_config", {"config_action": "view"}, None),
    (["config", "target.host"], "cmd_config", {"config_action": "view", "keys": ["target.host"]}, None),
    (["config", "--file", "-", "--label", "/x/c.yaml"], "cmd_config", {"file": "-", "label": "/x/c.yaml"}, None),
]


@pytest.mark.parametrize(("typed", "handler", "values", "notice"), CASES, ids=lambda v: " ".join(v)
                         if isinstance(v, list) else None)
def test_an_old_name_parses_to_its_new_form(typed: list[str], handler: str, values: dict[str, Any],
                                            notice: str | None) -> None:
    args = _parsed(typed)
    assert args.handler is getattr(commands, handler)
    for name, value in values.items():
        assert getattr(args, name) == value, name
    assert args.notice == notice


def test_every_alias_of_the_registry_has_a_case() -> None:
    typed = {tuple(case[0][:len(alias.old)]) for case in CASES for alias in surface.ALIASES}
    assert all(alias.old in typed for alias in surface.ALIASES), \
        [alias.old for alias in surface.ALIASES if alias.old not in typed]


def test_the_notices_are_the_designs_and_fit_76_columns() -> None:
    notices = {alias.notice for alias in surface.ALIASES if alias.notice}
    assert notices == {case[3] for case in CASES if case[3]}
    assert max(len(notice) for notice in notices) <= 76


def _fake(monkeypatch: pytest.MonkeyPatch, name: str) -> list[argparse.Namespace]:
    """The handler as a fake that prints a JSON document of what it was given."""
    seen: list[argparse.Namespace] = []

    def handler(args: argparse.Namespace) -> int:
        seen.append(args)
        print(json.dumps({"tables": getattr(args, "tables", None), "verbose": args.verbose}))
        return 0

    monkeypatch.setattr(commands, name, handler)
    return seen


def test_the_notice_is_printed_once_on_stderr_and_stdout_is_the_new_forms(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    seen = _fake(monkeypatch, "cmd_status")
    assert main([CONFIG, "status", "--tables", "--verbose", "--json"]) == 0
    new = capsys.readouterr()
    assert new.err == ""
    assert main([CONFIG, "tables", "--all", "--json"]) == 0
    old = capsys.readouterr()
    assert old.out == new.out and json.loads(old.out) == {"tables": "", "verbose": True}
    assert old.err == "note: dfr tables is now dfr status --tables\n"
    assert len(seen) == 2


def test_dfr_restart_runs_dfr_start_with_its_notice(monkeypatch: pytest.MonkeyPatch,
                                                    capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator.cli import start_cmd

    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(start_cmd, "run_start", lambda **kwargs: calls.append(kwargs) or 0)
    assert main([CONFIG, "restart"]) == 0
    assert capsys.readouterr().err == "note: dfr restart is now dfr start (it restarts replication if it is on)\n"
    assert calls and calls[0]["config_path"] == CONFIG


def test_a_bare_noun_prints_no_notice(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(commands, "cmd_dlq_list", lambda args: 0)
    assert main([CONFIG, "admin", "dlq"]) == 0
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("words", [["rollback", "--drill"], ["rollback", "--drill", "--verify"],
                                   ["rollback", "--json", "--drill"]])
def test_rollback_drill_is_a_usage_error_naming_the_dry_run(words: list[str], monkeypatch: pytest.MonkeyPatch,
                                                            capsys: pytest.CaptureFixture[str]) -> None:
    ran: list[object] = []
    monkeypatch.setattr(commands, "cmd_rollback", lambda args: ran.append(args) or 0)
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, *words])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    captured = capsys.readouterr()
    assert captured.out == "" and ran == []
    assert captured.err == ("error: rollback --drill is gone: the rehearsal is dfr rollback --dry-run\n"
                            "\n"
                            "next: [host] run it so (it asks nothing):\n"
                            "    dfr rollback --dry-run\n")
    assert max(len(line) for line in captured.err.splitlines()) <= 76


def test_no_alias_maps_drill() -> None:
    assert surface.rewrite(["rollback", "--drill"]) == (["rollback", "--drill"], None)


# An offer that changes something says so (it asks first), and one that needs a value is offered
# through its --help (the benchmark review of 2026-12-09, item 13).
_MEAN = "did you mean"
_CHANGES = "did you mean (it changes something; it asks first)"
_HELP = "see what it changes before you run it"


@pytest.mark.parametrize(("typed", "note", "offered"), [
    ("tabels", _MEAN, "dfr status --tables"), ("actvity", _MEAN, "dfr logs --activity"),
    ("restrat", _CHANGES, "dfr start"), ("disabel", _CHANGES, "dfr stop --disable"),
    ("pasword", _HELP, "dfr config set-password --help"), ("chek", _MEAN, "dfr check")])
def test_an_unknown_command_close_to_an_old_name_is_offered_its_new_form(
        typed: str, note: str, offered: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, typed])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    assert capsys.readouterr().err == f"error: unknown command {typed}\n\nnext: [host] {note}:\n    {offered}\n"


def test_a_rewritten_command_records_the_words_typed(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The activity log keeps what the operator typed (S7)."""
    from dsql_fallback_replicator import activity

    lines: list[str] = []
    monkeypatch.setattr(commands, "cmd_status", lambda args: 0)
    monkeypatch.setattr(activity, "write", lambda text, **kwargs: lines.append(text) or True)
    assert main([CONFIG, "tables", "--all"]) == 0
    assert len(lines) == 1 and " tables --all " in lines[0]


def test_the_help_of_an_old_name_is_its_new_forms(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        main([CONFIG, "tables", "--help"])
    assert capsys.readouterr().out.startswith("usage: dfr status ")
    assert cli_main.OLD_COMMANDS["tables"] == "status --tables"
