# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import argparse
import inspect
import io
import json
import os
import sys
import types
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import commands
from dsql_fallback_replicator.cli.main import main, parse_args, split_config
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode

from .runnable_checks import problems, rendered_problems


def run_help(argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == 0
    return capsys.readouterr().out


def test_help_shows_the_read_only_commands_and_the_admin_help_the_rest(capsys: pytest.CaptureFixture[str]) -> None:
    """S26: dfr --help is the read-only commands and a normal day's changes; dfr admin --help every
    other one, the runbook's groups and the machine's commands (test_help.py pins both screens)."""
    out = run_help(["--help"], capsys)
    for name in ("status", "check", "logs", "config", "shell", "start", "stop", "rollback"):
        assert f"\n  {name} " in out
    # What is behind the pointer (HELP-3).
    assert "Setup (configure, init, verify, teardown) and the runbook's commands:\n    dfr admin --help\n" in out
    out = run_help(["admin", "--help"], capsys)
    for name in ("configure", "config set", "config set-password NAME", "init", "verify", "teardown", "setup [FORM]",
                 "run"):
        assert f"\n  dfr {name}" in out
    for group in ("resync", "checkpoint", "mapping", "dlq", "state", "transactions"):
        assert f"\n  dfr admin {group}" in out
    for old in ("tables", "activity", "password", "restart", "disable", "service"):
        assert f"dfr {old} " not in out
    assert "status: 0 READY  1 DEGRADED  2 BROKEN  3 unavailable  4 FROZEN" in out


def test_admin_help_lists_groups(capsys: pytest.CaptureFixture[str]) -> None:
    out = run_help(["admin", "--help"], capsys)
    for group in commands.ADMIN_GROUPS:
        assert f"dfr admin {group}" in out
    # A group's own help is argparse's, with its actions.
    assert "unfreeze" in run_help(["admin", "state", "--help"], capsys)


@pytest.mark.parametrize(
    ("argv", "config", "command"),
    [
        (["status"], None, "status"),
        (["prod.yaml", "status"], "prod.yaml", "status"),
        (["configure", "--example"], None, "configure"),
        (["prod.yaml", "admin", "dlq", "list"], "prod.yaml", "admin"),
    ],
)
def test_configuration_file_comes_first_and_is_optional(argv: list[str], config: str | None, command: str) -> None:
    args = parse_args(argv)
    assert (args.config, args.command) == (config, command)


def test_common_options_work_before_and_after_the_command() -> None:
    assert parse_args(["--debug", "status"]).debug is True
    assert parse_args(["status", "--debug"]).debug is True
    assert parse_args(["prod.yaml", "admin", "state", "reset", "--no-color"]).no_color is True
    assert parse_args(["status"]).debug is False


def test_set_values_from_both_positions_are_kept_in_order() -> None:
    args = parse_args(["--set", "a.b=1", "prod.yaml", "status", "--set", "c.d=2"])
    assert args.overrides == ["a.b=1", "c.d=2"]


def test_example_config_needs_no_configuration_file(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["configure", "--example"]) == ExitCode.OK
    assert isinstance(yaml.safe_load(capsys.readouterr().out), dict)


def test_unimplemented_command_fails_loudly() -> None:
    with pytest.raises(ReplicatorError) as caught:
        commands.not_implemented("admin something")(argparse.Namespace())
    assert "`admin something` is not implemented" in caught.value.what and caught.value.action
    assert [c.text for c in caught.value.commands] == ["dfr configure --example"]


def test_every_command_has_a_handler() -> None:
    for argv in (["c.yaml", "init"], ["c.yaml", "run"], ["c.yaml", "status"], ["c.yaml", "rollback"],
                 ["c.yaml", "verify"], ["c.yaml", "admin", "resync", "--tables", "a.b"],
                 *[["c.yaml", "admin", group, action] for group, (_, actions) in commands.ADMIN_GROUPS.items()
                   for action in actions]):
        handler = parse_args(argv).handler
        assert getattr(handler, "__name__", "") != "handler", f"{argv} is not implemented"


def test_unknown_command_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as caught:
        main(["prod.yaml", "stauts"])
    assert caught.value.code == ExitCode.CONFIG_ERROR


def test_unexpected_error_is_redacted_and_hides_trace_without_debug(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def boom(args: Any) -> int:
        raise RuntimeError("connect failed: host=db password=hunter2")

    monkeypatch.setattr(commands, "cmd_transactions_show", boom)
    assert main(["prod.yaml", "admin", "transactions", "show"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "hunter2" not in err
    # E15: a bug in dfr, and where the report goes. The exception's type is the why, --verbose's
    # since the 2026-12-18 skeleton; the trace file holds it, redacted.
    assert "error: unexpected internal error: a bug in dfr\n  trace:" in err and "  why:" not in err
    assert "GitHub issue" in " ".join(err.split()) and "\n    dfr --version --verbose\n" in err
    assert "Traceback" not in err
    trace = Path(err.split("  trace:", 1)[1].split()[0]).read_text()
    assert "RuntimeError: connect failed: host=db password=***" in trace and "hunter2" not in trace


def test_debug_shows_redacted_trace(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    def boom(args: Any) -> int:
        raise RuntimeError("password=hunter2")

    monkeypatch.setattr(commands, "cmd_transactions_show", boom)
    assert main(["prod.yaml", "admin", "transactions", "show", "--debug"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    assert "Traceback" in err and "hunter2" not in err


def test_config_errors_exit_with_config_code(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    def bad(args: Any) -> int:
        raise ConfigError("the configuration is invalid", why="source.cluster_id: required value is missing")

    monkeypatch.setattr(commands, "cmd_transactions_show", bad)
    assert main(["prod.yaml", "admin", "transactions", "show"]) == ExitCode.CONFIG_ERROR
    # Line 1 alone: the why is --verbose's (the 2026-12-18 skeleton).
    err = capsys.readouterr().err
    assert err.endswith("\nerror: the configuration is invalid\n") and "why:" not in err, err


# ---------------------------------------------------------------- loading through the CLI


def test_config_path_falls_back_to_environment(tmp_path: Path, minimal: dict[str, Any]) -> None:
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(minimal))
    cfg = commands.load_config_from_args(parse_args(["status"]), environ={"DFR_CONFIG": str(path)})
    assert cfg.source.cluster_id == minimal["source"]["cluster_id"]


def test_set_reaches_the_loader_with_highest_precedence(tmp_path: Path, minimal: dict[str, Any]) -> None:
    path = tmp_path / "dfr.yaml"
    path.write_text(yaml.safe_dump(minimal))
    args = parse_args([str(path), "status", "--set", "concurrency.workers=2"])
    cfg = commands.load_config_from_args(args, environ={"DFR__CONCURRENCY__WORKERS": "3"})
    assert cfg.concurrency.workers == 2


def test_missing_config_path_explains_how_to_pass_one() -> None:
    with pytest.raises(ConfigError) as caught:
        commands.resolve_config_path(parse_args(["status"]), environ={})
    assert "DFR_CONFIG" in (caught.value.action or "")
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR
    # E19 (the 2026-12-07 output review): the commands on lines of their own, configure to write one.
    assert [c.text.split()[-1] for c in caught.value.commands] == ["status", "configure"]
    assert "--example" not in (caught.value.action or "")


def test_status_failures_exit_3_even_for_configuration_errors(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """21-7: monitoring must not mistake "status could not run" for a verdict."""
    assert main([str(tmp_path / "missing.yaml"), "status"]) == StatusExitCode.UNAVAILABLE
    assert "does not exist" in capsys.readouterr().err


# ---------------------------------------------------------------- the optional configuration file


@pytest.mark.parametrize(
    ("argv", "config", "path", "debug", "overrides"),
    [
        # With DFR_CONFIG set: argparse gave the first word to the optional positional ("invalid choice: dlq").
        (["admin", "dlq", "list"], None, ("admin", "dlq", "list"), False, []),
        (["admin", "checkpoint", "show", "--json"], None, ("admin", "checkpoint", "show"), False, []),
        # Through the documented alias, which ends in the file: an option before the command ended the
        # positional's turn ("invalid choice: prod.yaml").
        (["prod.yaml", "--debug", "status"], "prod.yaml", ("status", None, None), True, []),
        (["prod.yaml", "--set", "a.b=1", "status"], "prod.yaml", ("status", None, None), False, ["a.b=1"]),
        (["prod.yaml", "--no-color", "--set=a.b=1", "admin", "dlq", "list"], "prod.yaml", ("admin", "dlq", "list"),
         False, ["a.b=1"]),
        (["/etc/dfr/config", "status"], "/etc/dfr/config", ("status", None, None), False, []),
    ],
)
def test_the_configuration_file_is_found_before_any_command(argv: list[str], config: str | None,
                                                             path: tuple[str | None, ...], debug: bool,
                                                             overrides: list[str]) -> None:
    args = parse_args(argv)
    assert args.config == config
    assert (args.command, getattr(args, "admin_group", None), getattr(args, "admin_action", None)) == path
    assert (args.debug, args.overrides) == (debug, overrides)


@pytest.mark.parametrize("argv", [["prod.yaml", "--help"], ["verify", "--help"]])
def test_help_through_the_alias_and_without_a_file(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args(argv)
    assert caught.value.code == 0
    assert capsys.readouterr().out.startswith("usage: dsql-fallback-replicator [CONFIG.yaml] ")


@pytest.mark.parametrize("argv", [["prod.yaml"], [], ["prod.yaml", "--verbose"], ["--json", "prod.yaml"]])
def test_no_command_is_dfr_alone(argv: list[str]) -> None:
    """The file alone (the wrapper's dfr) is dfr alone: the next step, not "invalid choice:
    prod.yaml" nor a usage error (§4)."""
    args = parse_args(argv)
    assert args.command is None and args.handler is commands.cmd_next
    assert args.config == ("prod.yaml" if argv else None)
    assert (args.verbose, args.as_json) == ("--verbose" in argv, "--json" in argv)


def test_version_through_the_alias(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args(["prod.yaml", "--version"])
    assert caught.value.code == 0 and capsys.readouterr().out.startswith("dsql-fallback-replicator ")


@pytest.mark.parametrize(("argv", "word"), [(["stauts"], "stauts"), (["prod.yaml", "stauts"], "stauts"),
                                           # `run` is the value of --reason, not the command after the typo
                                           (["cutbak", "--apply", "--reason", "run"], "cutbak"),
                                           (["cutbak", "--reason", "run"], "cutbak")])
def test_a_misspelt_command_is_named_as_one(argv: list[str], word: str, tmp_path: Path,
                                            monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """With DFR_CONFIG set, a lone unknown word is a command typo, not a configuration file."""
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as caught:
        parse_args(argv)
    assert caught.value.code == ExitCode.CONFIG_ERROR
    assert f"error: unknown command {word}\n" in capsys.readouterr().err


def test_root_options_are_the_ones_allowed_between_the_file_and_the_command() -> None:
    from dsql_fallback_replicator.cli import main as cli

    assert set(cli.build_parser()._option_string_actions) == cli._ROOT_OPTIONS


@pytest.mark.parametrize(("argv", "code", "shows"), [
    (["prod", "--help"], 0, "usage: dsql-fallback-replicator [CONFIG.yaml] "),
    (["prod", "--version"], 0, "dsql-fallback-replicator "),
    (["prod", "stauts"], ExitCode.CONFIG_ERROR, "error: unknown command stauts"),
])
def test_a_file_name_without_an_extension_is_still_the_file(argv: list[str], code: int, shows: str, tmp_path: Path,
                                                            monkeypatch: pytest.MonkeyPatch,
                                                            capsys: pytest.CaptureFixture[str]) -> None:
    """`prod` in the working directory: --help and --version answered, not "invalid choice: 'prod'"
    (``prod`` alone, the file existing: dfr alone, test_no_command_is_dfr_alone)."""
    monkeypatch.chdir(tmp_path)
    if argv[1:] not in (["--help"], ["--version"]):
        (tmp_path / "prod").write_text("")
    with pytest.raises(SystemExit) as caught:
        parse_args(argv)
    assert caught.value.code == code
    captured = capsys.readouterr()
    assert shows in (captured.out if code == 0 else captured.err)


def test_a_configuration_file_after_the_command_says_where_it_goes(capsys: pytest.CaptureFixture[str]) -> None:
    """The default screen's next: says what to do (the 2026-12-18 skeleton prints no why:): put
    the file first, with the command as it runs, the file moved."""
    # status's usage errors are "status unavailable" (3), never a verdict code (F97).
    for argv, code, offered in ((["status", "prod.yaml"], StatusExitCode.UNAVAILABLE,
                                 "dsql-fallback-replicator prod.yaml status"),
                                (["admin", "prod.yaml", "dlq", "list"], ExitCode.CONFIG_ERROR,
                                 "dsql-fallback-replicator prod.yaml admin dlq list")):
        with pytest.raises(SystemExit) as caught:
            parse_args(argv)
        assert caught.value.code == code
        err = capsys.readouterr().err
        assert err.endswith(f"\n\nnext: [host] put the configuration file first:\n    {offered}\n"), err
        assert "why:" not in err, err
        # S27: the why line wraps at 76 columns; it is --verbose's (the 2026-12-18 skeleton).
        with pytest.raises(SystemExit) as caught:
            parse_args([*argv, "--verbose"])
        assert caught.value.code == code
        err = capsys.readouterr().err
        assert "why: the configuration file goes first, before the command" in err, err
        assert f"put the configuration file first: {offered}" in " ".join(err.split())
        assert max(len(line) for line in err.splitlines()) <= 76


@pytest.mark.parametrize(("argv", "hint"), [
    # A file is already first (through the alias as well): putting it first is no advice.
    (["c.yaml", "status", "other.yaml"], "a configuration file was already given (c.yaml); give only one"),
    (["/etc/dfr/config.yaml", "other.yaml", "status"],
     "a configuration file was already given (/etc/dfr/config.yaml); give only one"),
    # Not a misplaced file at all: a wrong option value.
    (["run", "--dry-run", "--duration", "x.yaml"], None),
])
def test_a_second_yaml_word_is_not_told_to_go_first(argv: list[str], hint: str | None,
                                                     capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args([*argv, "--verbose"])             # the why is --verbose's (the 2026-12-18 skeleton)
    # c.yaml status other.yaml is a status command: its usage errors exit 3 (F97).
    code = StatusExitCode.UNAVAILABLE if argv[1:2] == ["status"] else ExitCode.CONFIG_ERROR
    assert caught.value.code == code
    err = capsys.readouterr().err
    assert "put the configuration file first" not in err
    assert hint is None or hint in " ".join(err.split())
    if hint is None:
        return
    # What to do is the default screen's next: (no why: there): the command with only the file
    # that was given first.
    with pytest.raises(SystemExit) as caught:
        parse_args(argv)
    assert caught.value.code == code
    err = capsys.readouterr().err
    assert "why:" not in err and "put the configuration file first" not in err, err
    assert err.endswith(f"\n\nnext: [host] give only one configuration file:\n"
                        f"    dsql-fallback-replicator {argv[0]} status\n"), err


@pytest.mark.parametrize("argv", [["c.yaml", "rollback", "--a"], ["c.yaml", "admin", "dlq", "purge", "--a", "--y"],
                                  ["c.yaml", "status", "--verb"]])
def test_abbreviated_options_are_refused(argv: list[str]) -> None:
    """`rollback --a` was --apply and `admin dlq purge --a --y` deleted every dead letter."""
    with pytest.raises(SystemExit) as caught:
        parse_args(argv)
    assert caught.value.code == (StatusExitCode.UNAVAILABLE if "status" in argv else ExitCode.CONFIG_ERROR)


@pytest.mark.parametrize("at", range(4))
def test_common_options_work_between_every_word_of_an_admin_command(at: int) -> None:
    words = ["admin", "dlq", "list"]
    args = parse_args(["c.yaml", *words[:at], "--debug", "--no-color", *words[at:]])
    assert (args.debug, args.no_color, args.admin_group, args.admin_action) == (True, True, "dlq", "list")


def test_set_values_from_every_level_of_an_admin_command_are_kept_in_order() -> None:
    """Each level parses into its own namespace, copied over its parent's: a shared destination
    kept only the deepest level's values, and `admin --set ...` was read as the group name."""
    args = parse_args(["--set", "a=1", "c.yaml", "admin", "--set", "b=2", "dlq", "--set", "c=3", "list",
                       "--set", "d=4"])
    assert args.overrides == ["a=1", "b=2", "c=3", "d=4"]
    assert parse_args(["c.yaml", "admin", "--set", "e=5", "transactions", "--set", "f=6", "show"]).overrides \
        == ["e=5", "f=6"]


# ---------------------------------------------------------------- options outside their mode


def _refused(argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    """main() refuses the command line as a usage error before it reads the configuration (a
    --set after a command that refuses it is the parser's refusal, exit 2 as well)."""
    try:
        code = main(argv)
    except SystemExit as stop:
        code = stop.code
    assert code == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert "does not exist" not in err
    return err


@pytest.mark.parametrize(
    ("words", "message", "action"),
    [
        (["run", "--duration", "120"], "--duration applies to run --dry-run only",
         "next: [host] add --dry-run to read without writing, for example:\n    dfr run --dry-run --duration 2m"),
        (["run", "--max-records", "10", "--json"], "--max-records and --json apply to run --dry-run only",
         "next: [host] add --dry-run"),
        # A block of 2 lines stands between the copy markers (R-A of the 2026-12-08 output batch).
        (["run", "--json"], "--json applies to run --check or --dry-run only",
         "next: [host] see whether replication would start, or add --dry-run to read without writing:\n"
         f"  -- copy from here: 2 lines {'-' * 47}\n"
         "    dfr check\n    dfr run --dry-run --duration 2m\n"
         f"  -- to here {'-' * 63}"),
        (["run", "--verbose"], "--verbose applies to run --check or --dry-run only",
         "next: [host] see whether replication would"),
        (["run", "--check", "--duration", "5", "--max-records", "3"],
         "--duration and --max-records apply to run --dry-run only",
         "next: leave them out: the check reads no records"),
        # --dry-run next to --reset-crash-limit is refused too: the advice must not lead there.
        (["run", "--reset-crash-limit", "--duration", "5"], "--duration applies to run --dry-run only",
         "next: leave it out: resetting the crash limit only lets the service start again"),
        (["run", "--reset-crash-limit", "--json", "--max-records", "3"], "--max-records and --json apply to run --dry-run only",
         "next: leave them out: resetting the crash limit"),
        (["run", "--reset-crash-limit", "--verbose"], "--verbose applies to run --check or --dry-run only",
         "next: leave it out: resetting the crash limit"),
        (["verify", "--show-values"], "--show-values applies to one row only",
         "next: name the row with --tables and --pk, or leave it out"),
        (["verify", "--max-dsql-qps", "0"], "--max-dsql-qps must be positive", ""),
        (["admin", "transactions", "show", "--limit", "0"], "--limit must be at least 1", ""),
        # As rollback --apply's --reason: refused before the configuration is read (FE7).
        (["admin", "state", "unfreeze", "--yes"], "admin state unfreeze --yes needs --reason",
         'next: [host] say why, for the record kept with the unfreeze, confirmed:\n    dfr admin state unfreeze --yes '
         '--reason '
         '"<why you unfreeze>"'),
        (["admin", "state", "unfreeze", "--yes", "--reason", "  "], "admin state unfreeze --yes needs --reason", ""),
        (["config", "check", "x.yaml", "--label", "/tmp/x.yaml"], "--label applies to config --file - only", ""),
        (["config", "--file", "x.yaml", "--label", "/tmp/x.yaml"], "--label applies to config --file - only", ""),
        (["config", "--label", "/tmp/x.yaml"], "--label applies to config --file - only", ""),
        (["config", "--file", "-", "target.host"], "KEY applies to the installed configuration only",
         "next: leave it out to check the candidate"),
        (["config", "--file", "-", "--changed"], "--changed applies to the installed configuration only", ""),
        (["config", "set", "baseline.mode"], "'baseline.mode' is not KEY=VALUE, KEY+=ITEM, KEY-=ITEM or KEY=",
         "next: give each so, for example baseline.mode=snapshot"),
        (["config", "set", "+=x"], "'+=x' is not KEY=VALUE", ""),
        (["config", "add", "=x"], "'=x' is not KEY=VALUE", ""),
        # The commands that work on the files themselves would ignore --set.
        (["config", "--set", "a.b=1"], "--set does not apply to config\n", "next: leave it out"),
        (["config", "show", "--set", "a.b=1"], "--set does not apply to config\n", "next: leave it out"),
        (["--set", "a.b=1", "config"], "--set does not apply to config\n", "next: leave it out"),
        (["config", "set", "a.b=1", "--set", "a.b=1"], "--set does not apply to config set",
         "next: leave --set out: give each KEY=VALUE as a word of its own"),
        (["--set", "a.b=1", "teardown"], "--set does not apply to teardown",
         "next: leave it out: teardown takes down what the configuration names, read without overrides"),
        (["teardown", "--set=a.b=1"], "--set does not apply to teardown", "next: leave it out"),
        (["config", "set-password", "X", "--set", "a.b=1"], "--set does not apply to config set-password",
         "next: leave it out: this command works on the configuration files as the service reads them"),
        (["password", "set", "X", "--set", "a.b=1"], "--set does not apply to config set-password", ""),
        # stop reads no value of the files: its own why (the review of the safety batch, W6).
        (["stop", "--set", "a.b=1"], "--set does not apply to stop",
         "next: leave it out: stop acts on the service's unit, which runs without it"),
        (["logs", "--set", "a.b=1"], "--set does not apply to logs",
         "next: leave it out: logs reads the service's journal as the service writes it"),
        # A change runs with the service's configuration: dfr config set is the lasting way, and
        # rollback's checks are accepted with --force and its word (the benchmark review of
        # 2026-12-09, item 11), before the command's words or after them.
        # The why of each is --verbose's (the 2026-12-18 skeleton): test_an_ignored_option_s_why_is_verbose_s.
        (["start", "--set", "concurrency.workers=2"], "--set does not apply to start",
         "next: [host] change it for the service (shown, asked, undoable):\n    dfr config set concurrency.workers=2"),
        (["service", "start", "--set", "concurrency.workers=2"], "--set does not apply to start",
         "dfr config set concurrency.workers=2"),
        (["--set", "concurrency.workers=2", "init"], "--set does not apply to init",
         "dfr config set concurrency.workers=2"),
        (["init", "--set", "concurrency.workers=2", "--set", "verify.chunk_rows=500"], "--set does not apply to init",
         "next: [host] change them for the service (shown, asked, undoable):\n"
         "    dfr config set concurrency.workers=2 verify.chunk_rows=500"),
        (["verify", "--set=concurrency.workers=2"], "--set does not apply to verify",
         "dfr config set concurrency.workers=2"),
        # Only what config set takes is offered back: a key it does not know, a section, a list or
        # KEY= (it takes the key out) says why and is left out (the review of the safety batch, W9).
        (["start", "--set", "a.b=1"], "--set does not apply to start", "next: leave it out"),
        (["init", "--set", "concurrency=2", "--set", "concurrency.workers=2"], "--set does not apply to init",
         "next: [host] change it for the service (shown, asked, undoable):\n"
         "    dfr config set concurrency.workers=2"),
        (["init", "--set", "concurrency.workers="], "--set does not apply to init", "next: leave it out"),
        (["setup", "clone", "--set", "a.b=1"], "--set does not apply to setup", "next: leave it out"),
        (["admin", "state", "unfreeze", "--set", "concurrency.workers=2"],
         "--set does not apply to admin state unfreeze", "dfr config set concurrency.workers=2"),
        (["admin", "state", "--set", "a.b=1", "unfreeze"], "--set does not apply to admin state unfreeze", ""),
        (["admin", "--set", "a.b=1", "dlq", "purge"], "--set does not apply to admin dlq purge", ""),
        (["admin", "resync", "--all", "--set", "a.b=1"], "--set does not apply to admin resync", ""),
        (["admin", "transactions", "ack", "--set", "a.b=1"], "--set does not apply to admin transactions ack", ""),
        (["rollback", "--apply", "--reason", "x", "--set", "rollback.lag_threshold_seconds=900"],
         "--set does not apply to rollback --apply",
         "next: [host] change it for the service (shown, asked, undoable):\n"
         "    dfr config set rollback.lag_threshold_seconds=900"),
        (["--set", "a.b=1", "rollback", "--dry-run", "--verify"], "--set does not apply to rollback --verify", ""),
        # A value that hides a secret is never offered back.
        (["init", "--set", "target.password=hunter2"], "--set does not apply to init", "next: leave it out"),
        (["verify", "--tables", "app.t", "--pk", "1", "--yes"], "--yes applies to a table verify only", ""),
        (["rollback", "--yes"], "--yes applies to rollback --apply and --verify only", "next: leave it out"),
        (["rollback", "--dry-run", "--yes"], "--yes applies to rollback --apply and --verify only", ""),
        # G09 of the 2026-12-18 redesign: the options in the order typed, what they are for, and
        # the command without them; line 1 within 76 cells however many (X and N more, N options).
        (["logs", "--activity", "-f", "--errors"],
         "error: -f and --errors are for the service's log (dfr logs), not --activity",
         "next: [host] leave them out: dfr logs --activity"),
        # --since, --until and --grep filter the activity log too (other30); a unit's choice does not.
        (["logs", "--activity", "--resync"], "error: --resync is for the service's log (dfr logs), not --activity",
         "next: [host] leave it out: dfr logs --activity"),
        (["logs", "--activity", "--service"], "error: --service is for the service's log (dfr logs), not --activity",
         "next: [host] leave it out: dfr logs --activity"),
        (["logs", "--activity", "--errors", "-f", "--resync", "-p", "err", "-n", "3"],
         "error: 4 options are for the service's log (dfr logs), not --activity",
         "next: [host] leave them out: dfr logs --activity -n 3"),
        (["logs", "--activity", "-x", "-r", "--errors", "-f", "--no-pager", "-e"],
         "error: -x and 5 more are for the service's log (dfr logs), not --activity",
         "next: [host] leave them out: dfr logs --activity"),
        (["logs", "--activity", "--output", "json"], "error: --output takes no format with --activity",
         "next: [host] leave out the format: dfr logs --activity --output"),
        (["verify", "--tables", "app.t", "--pk", "1", "--chunk-rows", "5", "--max-dsql-qps", "2", "--skip-extra-rows",
          "--wait-for-replication"],
         "--chunk-rows, --max-dsql-qps, --skip-extra-rows and --wait-for-replication apply to a table verify only",
         "next: leave them out to compare one row"),
        (["verify", "--tables", "app.t", "--pk", "1", "--max-dsql-qps", "2"], "--max-dsql-qps applies to a table verify only",
         "next: leave it out to compare one row"),
        # No --apply: the advice is the command without the option (D108), not the --apply that
        # freezes replication; in a terminal rollback asks for the reason and force itself (D36).
        (["rollback", "--reason", "DSQL outage"], "--reason applies to --apply only",
         "next: [host] leave it out: in a terminal, rollback asks for the reason, and for force when a check fails:\n"
         "    dfr rollback"),
        (["rollback", "--force"], "--force applies to --apply only",
         "next: [host] leave it out: in a terminal, rollback asks for the reason, and for force when a check fails:\n"
         "    dfr rollback"),
        (["rollback", "--force", "--reason", "x"], "--force and --reason apply to --apply only",
         "next: [host] leave them out: in a terminal, rollback asks"),
        (["rollback", "--force", "--verify"], "--force applies to --apply only", "fails:\n    dfr rollback --verify"),
        (["rollback", "--dry-run", "--force"], "--force applies to --apply only",
         "next: [host] leave it out: the dry run changes nothing but its audit record:\n    dfr rollback --dry-run"),
        (["rollback", "--dry-run", "--force", "--reason", "quarterly"], "--force and --reason apply to --apply only",
         "next: [host] leave them out: the dry run changes nothing but its audit record:\n    dfr rollback --dry-run"),
        # Without a terminal --apply asks nothing: the fix is a script's line, with --yes, confirmed
        # (A-S1 of batch A's review); the flags typed are carried (A-C6). In a terminal it is a
        # person's: test_rollback_apply_s_missing_reason_fix_follows_what_asks.
        (["rollback", "--apply"], "rollback --apply needs --reason",
         'next: [host] say why, for the incident record, confirmed:\n'
         '    dfr rollback --apply --yes --reason "<why you roll back>"'),
        (["rollback", "--apply", "--yes", "--force"], "rollback --apply needs --reason",
         'next: [host] say why, for the incident record, confirmed:\n'
         '    dfr rollback --apply --yes --force --reason "<why you roll back>"'),
        (["verify", "--tables", "app.a,app.b", "--pk", "1"], "one row needs exactly one table",
         "--tables SCHEMA.TABLE --pk VALUE"),
        (["admin", "dlq", "list", "--raw"], "--raw applies to --json only", "next: add --json"),
        (["admin", "dlq", "--raw"], "--raw applies to --json only", "next: add --json"),
    ],
)
def test_options_that_would_be_ignored_are_refused(words: list[str], message: str, action: str, tmp_path: Path,
                                                   capsys: pytest.CaptureFixture[str]) -> None:
    """Without --dry-run, `run --duration 120` started the real replicator: lease, writes, checkpoints."""
    err = _refused([str(tmp_path / "missing.yaml"), *words], capsys)
    flat = " ".join(err.split())              # S27: the error and its note wrap at 76 columns
    assert " ".join(message.split()) in flat and " ".join(action.split()) in flat
    assert "Add --apply" not in err and "why:" not in err and "hunter2" not in err
    assert rendered_problems(err) == []


@pytest.mark.parametrize(("words", "why"), [
    (["start", "--set", "concurrency.workers=2"], "why: this command acts with the configuration the service runs with "
                                                  "next: [host] change it"),
    (["start", "--set", "a.b=1"], "why: this command acts with the configuration the service runs with a.b is not a "
                                  "configuration key config set KEY=VALUE changes a value for the service "
                                  "next: leave it out"),
    (["init", "--set", "concurrency=2", "--set", "concurrency.workers=2"], "concurrency is a section, not a key"),
    (["init", "--set", "concurrency.workers="], "config set KEY=VALUE changes a value for the service next: leave it out"),
    (["setup", "clone", "--set", "a.b=1"], "the admin shell gets the script from the host again, without it"),
    (["rollback", "--apply", "--reason", "x", "--set", "rollback.lag_threshold_seconds=900"],
     "a check that fails is accepted with --force (in a terminal, by typing force), and recorded "
     "rollback --dry-run takes it without --verify, to rehearse with the value "
     "next: [host] change it for the service (shown, asked, undoable): dfr config set rollback.lag_threshold_seconds=900"),
    (["init", "--set", "target.password=hunter2"], "config set KEY=VALUE changes a value for the service "
                                                   "next: leave it out"),
])
def test_an_ignored_option_s_why_is_verbose_s(words: list[str], why: str, tmp_path: Path,
                                              capsys: pytest.CaptureFixture[str]) -> None:
    """The why of a refused option is --verbose's since the 2026-12-18 skeleton: the default
    screen is the error, one blank line and next:."""
    err = _refused([str(tmp_path / "missing.yaml"), *words, "--verbose"], capsys)
    assert " ".join(why.split()) in " ".join(err.split()) and "hunter2" not in err, err
    assert rendered_problems(err) == []


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


@pytest.mark.parametrize(("words", "terminal", "fix", "confirmed"), [
    (["--apply"], True, 'dfr rollback --apply --reason "<why you roll back>"', False),
    (["--apply", "--force"], True, 'dfr rollback --apply --force --reason "<why you roll back>"', False),
    (["--apply", "--yes"], True, 'dfr rollback --apply --yes --reason "<why you roll back>"', True),
    (["--apply", "--json"], True, 'dfr rollback --apply --reason "<why you roll back>"', False),
    (["--apply", "--json"], False, 'dfr rollback --apply --yes --reason "<why you roll back>"', True),
    (["--apply"], False, 'dfr rollback --apply --yes --reason "<why you roll back>"', True),
    (["--apply", "--verify"], False, 'dfr rollback --apply --yes --verify --reason "<why you roll back>"', True),
])
def test_rollback_apply_s_missing_reason_fix_follows_what_asks(words: list[str], terminal: bool, fix: str,
                                                               confirmed: bool, monkeypatch: pytest.MonkeyPatch,
                                                               ) -> None:
    """A-C6 and A-S1 of batch A's review: the fix of ``rollback --apply`` without ``--reason``
    carries the flags typed; it is a script's line (``--yes``, confirmed, the --json error's
    ``confirmed: true`` as before) where --apply asks nothing (``--yes``, no terminal), and a
    person's at a terminal, where it shows the checks and asks the word; with --json too, which
    is refused there (re-test batch 1, P-26)."""
    from dsql_fallback_replicator.cli import prompt

    monkeypatch.delenv(prompt.NO_PROMPT_ENV, raising=False)
    monkeypatch.setattr(sys, "stdin", _Tty() if terminal else io.StringIO())
    monkeypatch.setattr(sys, "stdout", _Tty() if terminal else io.StringIO())
    with pytest.raises(ConfigError) as refused:
        commands.cmd_rollback(parse_args(["c.yaml", "rollback", *words]))
    assert [(c.text, c.confirmed) for c in refused.value.commands] == [(fix, confirmed)]
    assert problems(refused.value.commands) == []


def test_reset_crash_limit_and_dry_run_are_one_or_the_other() -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args(["c.yaml", "run", "--reset-crash-limit", "--dry-run"])
    assert caught.value.code == ExitCode.CONFIG_ERROR


def test_dry_run_fills_in_its_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator import services
    from dsql_fallback_replicator.cli import shadow_cmd

    seen: dict[str, Any] = {}
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: None)
    monkeypatch.setattr(services, "default_services", lambda cfg: None)
    monkeypatch.setattr(shadow_cmd, "run_shadow", lambda cfg, svc, **kw: seen.update(kw) or 0)
    assert commands.cmd_run(parse_args(["c.yaml", "run", "--dry-run"])) == 0
    assert (seen["seconds"], seen["records"]) == (120.0, 100_000)
    commands.cmd_run(parse_args(["c.yaml", "run", "--dry-run", "--duration", "5", "--max-records", "7"]))
    assert (seen["seconds"], seen["records"]) == (5.0, 7)
    for text, seconds in (("30s", 30.0), ("2m", 120.0), ("1h", 3600.0), ("90", 90.0)):
        commands.cmd_run(parse_args(["c.yaml", "run", "--dry-run", "--duration", text]))
        assert seen["seconds"] == seconds
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "run", "--dry-run", "--duration", "2 minutes"])


@pytest.mark.parametrize("command", [["verify"], ["admin", "resync"]])
def test_repeated_tables_are_all_kept(command: list[str]) -> None:
    """--pk, --id and --shard are repeatable; a repeated --tables kept only the last value, so verify
    could report every table matching after scanning one."""
    args = parse_args(["c.yaml", *command, "--tables", "app.a,app.b", "--tables", "app.c"])
    assert args.tables == "app.a,app.b,app.c"
    assert parse_args(["c.yaml", *command, "--tables", "app.a"]).tables == "app.a"


class _Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


@pytest.mark.parametrize(("words", "mode", "gate"), [
    (["rollback"], "rollback", "ask"), (["rollback", "--dry-run"], "dry-run", "go"),
    (["rollback", "--dry-run", "--json"], "dry-run", "go"), (["rollback", "--json"], "rollback", "ask"),
    (["rollback", "--verify"], "rollback", "ask"), (["rollback", "--verify", "--yes"], "rollback", "go"),
    # verify asks nothing since the 2026-12-18 redesign: the dry run with --verify asks nothing either.
    (["rollback", "--dry-run", "--verify"], "dry-run", "go"), (["rollback", "--dry-run", "--verify", "--yes"],
                                                               "dry-run", "go"),
    (["rollback", "--apply", "--reason", "x"], "apply", "ask"),
])
def test_rollback_reaches_run_cutback_in_its_mode(words: list[str], mode: str, gate: str,
                                                  monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    """In a fake terminal: no flag is D36's flow (mode rollback, which asks); --dry-run is always
    the dry run and its gate asks nothing (S44), with --verify too (verify asks nothing)."""
    calls, _ = _record_calls(monkeypatch, "cutback_cmd", "run_cutback")
    monkeypatch.setattr(sys, "stdin", _Terminal())
    monkeypatch.setattr(sys, "stdout", _Terminal())
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    args = parse_args(["c.yaml", *words])
    assert args.handler(args) == 3
    [(_, kwargs)] = calls
    assert (kwargs["options"].mode, kwargs["gate"].mode) == (mode, gate)
    assert sys.stdout.getvalue() == ""            # asks nothing itself


def test_the_cutback_modes() -> None:
    from typing import get_args

    from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, Mode

    assert set(get_args(Mode)) == {"rollback", "dry-run", "apply"}
    assert CutbackOptions().mode == "rollback"


@pytest.mark.parametrize(("words", "write", "yes", "rest"), [
    (["shell", "target"], False, False, []),
    (["shell", "target", "-c", "SELECT 1"], False, False, ["-c", "SELECT 1"]),
    (["shell", "target", "--write"], True, False, []),
    (["shell", "target", "--write", "--yes", "-c", "UPDATE t SET a = 1"], True, True, ["-c", "UPDATE t SET a = 1"]),
    (["shell", "dsql", "--yes", "--write"], True, True, []),
    (["shell", "--write", "dsql", "-f", "x.sql"], True, False, ["-f", "x.sql"]),
    (["shell", "--write", "--yes", "target"], True, True, []),
    # After the client's first word they are the client's (client_arguments refuses --write there).
    (["shell", "target", "-c", "x", "--write"], False, False, ["-c", "x", "--write"]),
])
def test_the_shells_own_options_come_right_after_target_or_dsql(words: list[str], write: bool, yes: bool,
                                                                 rest: list[str]) -> None:
    """S22, S23: the class follows --write (surface.classify reads args.write)."""
    from dsql_fallback_replicator.cli import surface

    args = parse_args(["c.yaml", *words])
    assert (args.write, args.yes, args.rest) == (write, yes, rest)
    assert surface.classify(args, interactive=False) == ("write" if write else "read-only")


def test_the_handlers_gate_follows_yes_and_the_terminal(monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    calls, _ = _record_calls(monkeypatch, "verify_cmd", "run_verify")
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    # verify asks nothing in a terminal since the 2026-12-18 redesign (G08): its gate goes there;
    # without a terminal --yes is still what compares.
    for terminal, words, mode in ((False, ["verify"], "preview"), (False, ["verify", "--yes"], "go"),
                                  (True, ["verify"], "go"), (True, ["verify", "--yes"], "go")):
        monkeypatch.setattr(sys, "stdin", _Terminal() if terminal else io.StringIO())
        monkeypatch.setattr(sys, "stdout", _Terminal() if terminal else io.StringIO())
        args = parse_args(["c.yaml", *words])
        args.handler(args)
        assert calls[-1][1]["gate"].mode == mode, (terminal, words)


@pytest.mark.parametrize(("environ", "terminal", "mode"), [
    ({}, True, "ask"), ({"INVOCATION_ID": "x"}, True, "go"), ({}, False, "go"), ({"DFR_NO_PROMPT": "1"}, True, "go"),
])
def test_run_asks_only_in_a_terminal_outside_systemd(environ: dict[str, str], terminal: bool, mode: str,
                                                     monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    """S37: systemd's run (no terminal, or INVOCATION_ID) goes; a foreground run in a terminal gets
    a gate that asks (its question is run_replicator's)."""
    from dsql_fallback_replicator import logs

    calls, _ = _record_calls(monkeypatch, "run_cmd", "run_replicator")
    monkeypatch.setattr(logs, "configure_logging", lambda level: None)
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "stdin", _Terminal() if terminal else io.StringIO())
    monkeypatch.setattr(sys, "stdout", _Terminal() if terminal else io.StringIO())
    monkeypatch.setattr(commands.activity, "started", lambda: None)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: types.SimpleNamespace(
        observability=types.SimpleNamespace(log_level="INFO")))
    args = parse_args(["c.yaml", "run"])
    args.handler(args)
    assert calls[-1][1]["gate"].mode == mode


def test_setup_notes_the_tools_version_for_the_preparation_form(monkeypatch: pytest.MonkeyPatch,
                                                                loaded: None) -> None:
    """S35: dfr setup (the preparation: bare, prepare, or aws, its old name) adds this host's tools
    (``tools N``, N ``surface.TOOLS_VERSION``) to its activity line; another form does not."""
    from dsql_fallback_replicator import activity, host
    from dsql_fallback_replicator.cli import setup_cmd, setup_forms, surface

    monkeypatch.setattr(host, "instance_role", lambda: None)
    monkeypatch.setattr(host, "ec2_instance_id", lambda: None)
    monkeypatch.setattr(setup_cmd, "render_cli", lambda *a, **k: "")
    monkeypatch.setattr(setup_forms, "render_stream", lambda *a, **k: "")
    notes: list[str] = []
    monkeypatch.setattr(activity, "note", notes.append)
    for words in (["setup"], ["setup", "prepare"], ["setup", "aws"], ["setup", "stream"]):
        args = parse_args(["c.yaml", *words])
        assert args.handler(args) == 0
    assert notes == [f"tools {surface.TOOLS_VERSION}"] * 3


# ---------------------------------------------------------------- the P1 entries and their handlers (§2.6)

NEW_ENTRIES = [
    ["run", "--check"], ["run", "--check", "--json", "--verbose"], ["run", "--dry-run", "--verbose", "--json"],
    ["init", "--verbose", "--json"], ["rollback", "--verbose"], ["verify", "--verbose"],
    ["verify", "--chunk-rows", "5"],
    ["admin", "resync", "--all", "--verbose"], ["admin", "resync", "--tables", "app.t", "--yes", "--foreground"],
    ["admin", "mapping", "refresh", "--verbose"], ["admin", "checkpoint", "reset", "--all", "--json", "--verbose"],
    ["setup", "stream"], ["setup", "teardown"],
    ["admin", "state", "unfreeze", "--yes", "--reason", "a new migration"],
    ["config", "check"], ["config", "check", "-", "--label", "/home/ssm-user/c.yaml", "--json", "--verbose"],
    ["config", "check", "candidate.yaml"], ["config", "show"],
    ["config", "show", "target.host", "baseline", "--changed", "--json"],
    ["config", "set", "target.host=x.example.com", "baseline.start=null"],
    ["config", "set", "target.host=x.example.com", "--by", "setup-clone"],
    ["config", "add", "mapping.exclude=app.t"], ["config", "remove", "mapping.exclude=app.t"],
    ["config", "unset", "target.host", "baseline.start"],
    ["password", "set", "DFR_TARGET_PASSWORD"],
    ["service", "start"], ["service", "stop"], ["service", "restart"], ["service", "disable"],
    ["teardown"], ["teardown", "--yes", "--delete-clone"],
    ["tables", "--all"], ["admin", "dlq", "replay", "--all", "--yes"],
    ["admin", "transactions", "ack", "--all", "--yes"],
    # This change's surface (§2.1–§2.3), every option once.
    [], ["--verbose"], ["--json"],
    ["status", "--tables"], ["status", "--tables", "app.a,app.b", "--verbose", "--json"],
    ["status", "-v", "--watch", "2"],
    ["check"], ["check", "--verbose", "--json", "--accept-row-count-mismatch", "--exclude-unsupported-tables",
                "--accept-inactive-slots", "--accept-rds-superuser", "--strict", "--for-start", "--again", "start"],
    ["logs", "--activity"], ["logs", "--activity", "-n", "5", "--output"], ["logs", "--activity", "--lines", "5"],
    ["logs", "--errors", "-f", "--since", "1h", "--until", "now", "-n", "50", "-e", "--no-pager", "-o", "cat",
     "--grep", "x", "-r", "-x", "-p", "err"],
    ["logs", "-S", "1h", "-U", "now", "--follow", "--pager-end", "--reverse", "--catalog", "-g", "x",
     "--priority", "4", "--output=json"],
    ["logs", "--resync", "-f"], ["logs", "--service", "-e"],
    ["logs", "--activity", "--since", "-1h", "--until", "-5m", "--grep", "resync", "-n", "5"],
    ["logs", "--activity", "-S", "-2d", "-U", "now"],
    ["config"], ["config", "target.host", "baseline"], ["config", "--changed"], ["config", "--verbose", "--json"],
    ["config", "--file", "-", "--label", "/home/ssm-user/c.yaml"], ["config", "--file", "candidate.yaml"],
    ["config", "set", "a.b=1", "c.d+=x", "e.f-=y", "g.h=", "i.j=null", "--yes"],
    ["config", "set", "target.host=h", "--by", "setup-clone", "--yes"], ["config", "set-password", "X"],
    ["shell", "target"], ["shell", "dsql", "-c", "SELECT 1"], ["shell", "target", "--write", "--yes", "-c", "x"],
    ["shell", "--write", "--yes", "dsql"],
    ["configure"], ["configure", "--example"],
    ["init", "--confirm-migration-complete", "--accept-row-count-mismatch", "--exclude-unsupported-tables",
     "--strict", "--accept-inactive-slots", "--accept-rds-superuser", "--yes", "--verbose", "--json",
     "--expect", "0123456789abcdef", "--again", "start"],
    ["start"], ["start", "--force", "--yes", "--verbose", "--confirm-migration-complete",
                "--accept-row-count-mismatch", "--exclude-unsupported-tables", "--accept-inactive-slots",
                "--accept-rds-superuser"],
    ["stop"], ["stop", "--disable", "--yes"],
    ["verify", "--yes"], ["verify", "--tables", "app.t", "--pk", "1", "--show-values"],
    ["rollback"], ["rollback", "--dry-run"], ["rollback", "--dry-run", "--json", "--verbose"],
    ["rollback", "--verify", "--yes"], ["rollback", "--apply", "--reason", "x", "--force"],
    ["teardown", "--yes", "--delete-clone"], ["setup", "clone"], ["setup", "sql"], ["setup", "ddl"],
    ["run"], ["run", "--yes"], ["run", "--reset-crash-limit", "--yes"],
    ["run", "--dry-run", "--duration", "30s", "--max-records", "20000", "--json"],
    ["admin", "resync", "--all", "--restart", "--yes", "--verbose", "--json", "--chunk-rows", "5"],
    ["admin", "checkpoint"], ["admin", "checkpoint", "--json"],
    ["admin", "checkpoint", "reset", "--shard", "s", "--to", "oldest", "--accept-stream-replaced", "--yes"],
    ["admin", "checkpoint", "replay", "--table", "app.t", "--since", "2026-12-01T00:00:00Z", "--yes", "--json"],
    ["admin", "mapping", "refresh", "--yes", "--verbose", "--json"], ["admin", "mapping", "export"],
    ["admin", "dlq"], ["admin", "dlq", "--status", "all", "--table", "app.t", "--limit", "5", "--verbose", "--json",
                       "--raw"],
    ["admin", "dlq", "replay", "--id", "3", "--yes", "--json"], ["admin", "dlq", "purge", "--replayed", "--yes"],
    ["admin", "state", "unfreeze", "--yes", "--reason", "x"], ["admin", "state", "reset", "--yes"],
    ["admin", "state", "drop", "--yes", "--force", "--drop-freeze", "--drop-shared-canary"],
    ["admin", "transactions"], ["admin", "transactions", "--status", "open", "--status", "acked", "--limit", "5",
                                "--json"],
    ["admin", "transactions", "ack", "--tx", "t1", "--yes"],
]


@pytest.mark.parametrize("words", NEW_ENTRIES, ids=lambda words: " ".join(words))
def test_every_new_entry_parses_with_a_handler(words: list[str]) -> None:
    args = parse_args(["c.yaml", *words])
    assert args.config == "c.yaml"
    assert getattr(args.handler, "__name__", "") != "handler", words


@pytest.mark.parametrize("words", [
    ["setup", "alarms"],                                    # D48: there is no alarms form
    ["run", "--check", "--dry-run"], ["run", "--check", "--reset-crash-limit"],
    ["config", "set"], ["config", "set", "a=b", "--by", "someone"], ["config", "view", "--file"],
    ["config", "set-password"], ["config", "--last", "3"],
    ["password"], ["password", "set"], ["service"], ["service", "reload"],
    ["teardown", "--delete"], ["rollback", "--apply", "--dry-run"], ["logs", "--vacuum-size=1M"], ["logs", "-D", "x"],
    ["check", "--confirm-migration-complete"], ["start", "--strict"], ["stop", "--force"],
    ["check", "--again", "rollback"], ["restart", "--disable"],
], ids=lambda words: " ".join(words))
def test_what_the_parser_refuses_is_a_usage_error(words: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        parse_args(["c.yaml", *words])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    capsys.readouterr()


def test_status_tables_refuses_watch_as_status_does(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """S19; a status command's usage errors are "status unavailable" (3), never a verdict (F97), the
    old name's included."""
    assert main([str(tmp_path / "missing.yaml"), "status", "--tables", "--watch"]) == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    assert "--watch does not apply to status --tables" in err and "does not exist" not in err
    with pytest.raises(SystemExit) as caught:
        parse_args(["c.yaml", "tables", "--all", "--table"])
    assert caught.value.code == StatusExitCode.UNAVAILABLE


@pytest.mark.parametrize(("words", "said"), [
    (["status", "--tables", "app.ordrs"],
     "app.ordrs is not a DSQL table of this mapping next: [host] did you mean: dfr status --tables app.orders"),
    (["status", "--tables", "app.orders,app.itms,app.orders"],
     "app.itms is not a DSQL table of this mapping next: [host] did you mean: dfr status --tables app.orders,app.items"),
    (["status", "--tables", "shop.user"], "next: [host] did you mean: dfr status --tables shop.users"),   # a target name
    (["tables", "--table", "app.ordrs"], "next: [host] did you mean: dfr status --tables app.orders"),     # the old name
    (["status", "--tables", "app.zzz"],
     "app.zzz is not a DSQL table of this mapping next: [host] these are the tables of this mapping: "
     "dfr status --tables --verbose"),
    (["status", "--tables", "app.zzz,app.ordrs"],
     # The why (did you mean app.orders for app.ordrs?) is --verbose's (the 2026-12-18 skeleton).
     "app.zzz, app.ordrs are not DSQL tables of this mapping next: [host] "
     "these are the tables of this mapping: dfr status --tables --verbose"),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_a_mistyped_table_is_refused_with_the_closest_names(
        words: list[str], said: str, monkeypatch: pytest.MonkeyPatch, loaded: None,
        capsys: pytest.CaptureFixture[str]) -> None:
    """A name the mapping does not have is the operator's input: the command with the closest
    names, which runs as printed. Exit 3 as every status usage error (F97, S19; 2 is BROKEN)."""
    from dsql_fallback_replicator.cli import admin_mapping
    from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping

    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    found = MappingSet("aurora-mysql", {t.source_key: t for t in (
        TableMapping("app.orders", "app.orders", Classification.OK),
        TableMapping("app.items", "app.items", Classification.OK),
        TableMapping("app.users", "shop.users", Classification.OK))}, now, now, now)
    monkeypatch.setattr(admin_mapping, "_load", lambda cfg, services: (None, None, found))
    assert main(["c.yaml", *words]) == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    assert said in " ".join(err.split()), err
    assert rendered_problems(err, strict_width=True, tolerate=()) == []


def test_a_table_screen_that_cannot_be_read_is_still_status_unavailable(
        monkeypatch: pytest.MonkeyPatch, loaded: None, capsys: pytest.CaptureFixture[str]) -> None:
    """The mapping not read is its own error, read once (an outage is not waited for twice); a
    refusal whose mapping is not read the second time, or has the names, stays as it was."""
    from dsql_fallback_replicator.cli import admin_mapping
    from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping

    reads: list[str] = []

    def lost(cfg: Any, services: Any) -> Any:
        reads.append("lost")
        raise ReplicatorError("the target connection was lost")

    monkeypatch.setattr(admin_mapping, "_load", lost)
    for words in (["--tables", "app.orders"], ["--tables"]):
        reads.clear()
        assert main(["c.yaml", "status", *words]) == StatusExitCode.UNAVAILABLE
        assert "the target connection was lost" in capsys.readouterr().err and reads == ["lost"]
    refusal = ReplicatorError("app.ordrs is not a DSQL table of this mapping")
    monkeypatch.setattr(admin_mapping, "run_show", lambda *a, **k: (_ for _ in ()).throw(refusal))
    reads.clear()
    assert main(["c.yaml", "status", "--tables", "app.ordrs"]) == StatusExitCode.UNAVAILABLE
    assert "next: did you mean" not in capsys.readouterr().err and reads == ["lost"]      # read again: lost
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    found = MappingSet("aurora-mysql", {"app.ordrs": TableMapping("app.ordrs", "app.ordrs", Classification.OK)},
                       now, now, now)
    monkeypatch.setattr(admin_mapping, "_load", lambda cfg, services: (None, None, found))
    assert main(["c.yaml", "status", "--tables", "app.ordrs"]) == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    assert "app.ordrs is not a DSQL table" in err and "did you mean" not in err             # it has the name


@pytest.mark.parametrize(("argv", "config", "rest"), [
    (["/etc/dfr/config.yaml", "config", "check", "-", "--label", "/tmp/c.yaml"], "/etc/dfr/config.yaml",
     ["config", "check", "-", "--label", "/tmp/c.yaml"]),
    (["config", "show"], None, ["config", "show"]),
    (["config", "check", "candidate.yaml"], None, ["config", "check", "candidate.yaml"]),
    (["prod.yaml", "password", "set", "X"], "prod.yaml", ["password", "set", "X"]),
    (["password", "set", "X"], None, ["password", "set", "X"]),
    (["/etc/dfr/config.yaml", "service", "start"], "/etc/dfr/config.yaml", ["service", "start"]),
    (["service", "stop"], None, ["service", "stop"]),
    (["prod.yaml", "teardown", "--yes"], "prod.yaml", ["teardown", "--yes"]),
    (["teardown"], None, ["teardown"]),
    # This change's commands and the old names.
    (["prod.yaml", "check"], "prod.yaml", ["check"]), (["check"], None, ["check"]),
    (["logs", "--activity"], None, ["logs", "--activity"]), (["prod.yaml", "start"], "prod.yaml", ["start"]),
    (["stop", "--disable"], None, ["stop", "--disable"]), (["tables"], None, ["tables"]),
    (["activity"], None, ["activity"]), (["restart"], None, ["restart"]), (["disable"], None, ["disable"]),
    (["prod.yaml", "--verbose"], "prod.yaml", ["--verbose"]), (["prod.yaml", "--json", "status"], "prod.yaml",
                                                                ["--json", "status"]),
    (["prod.yaml"], "prod.yaml", []),
])
def test_the_new_commands_are_commands_not_configuration_files(argv: list[str], config: Optional[str],
                                                              rest: list[str]) -> None:
    assert split_config(argv) == (config, rest)


# The contracted calls: (command line, module, function, keywords the handler passes, values to check).
CONTRACTS = [
    (["run", "--check", "--json", "--verbose"], "check_cmd", "run_check",
     {"config_label", "out", "as_json", "color", "verbose"},
     {"as_json": True, "verbose": True, "config_label": "c.yaml"}),
    (["run", "--dry-run", "--verbose"], "shadow_cmd", "run_shadow",
     {"seconds", "records", "out", "as_json", "verbose", "config_label", "color"},
     {"verbose": True, "config_label": "c.yaml", "seconds": 120.0}),
    (["init", "--verbose", "--json"], "init_cmd", "run_init",
     {"config_label", "out", "color", "options", "verbose", "as_json", "gate", "expect", "again"},
     {"verbose": True, "as_json": True, "expect": None, "again": "init"}),
    (["init", "--yes", "--json", "--expect", "0123456789abcdef", "--again", "start"], "init_cmd", "run_init",
     {"config_label", "out", "color", "options", "verbose", "as_json", "gate", "expect", "again"},
     {"expect": "0123456789abcdef", "again": "start"}),
    (["rollback", "--verbose"], "cutback_cmd", "run_cutback",
     {"config_label", "out", "options", "as_json", "color", "verbose", "stdin", "gate"}, {"verbose": True}),
    (["verify", "--verbose"], "verify_cmd", "run_verify",
     {"tables", "chunk_rows", "rps", "as_of_replicated", "extra", "out", "as_json", "verbose", "gate"},
     {"verbose": True}),
    (["admin", "mapping", "refresh", "--verbose"], "admin_mapping", "run_refresh",
     {"out", "as_json", "verbose", "gate"}, {"verbose": True}),
    (["admin", "checkpoint", "replay", "--table", "app.t", "--since", "2026-12-01T00:00:00Z", "--yes"],
     "admin_checkpoint", "run_replay",
     {"shard", "from_seq", "to_seq", "table", "pk", "since", "out", "as_json", "gate"}, {"table": "app.t"}),
    (["admin", "checkpoint", "reset", "--all", "--to", "oldest", "--yes", "--json", "--verbose"], "admin_checkpoint",
     "run_reset", {"shards", "all_shards", "to", "to_timestamp", "yes", "acknowledge_stream_replaced", "out", "as_json",
                   "verbose", "stdin", "color"},
     {"as_json": True, "verbose": True, "to": "trim-horizon", "color": False}),
    (["admin", "resync", "--all", "--yes", "--verbose", "--foreground"], "admin_tables", "run_snapshot",
     {"tables", "chunk_rows", "restart", "out", "yes", "as_json", "verbose", "foreground", "stdin", "color"},
     {"verbose": True, "foreground": True, "yes": True}),
    (["admin", "dlq", "replay", "--all", "--yes"], "admin_dlq", "run_replay",
     {"ids", "replay_all", "out", "as_json", "table", "yes", "stdin", "color"}, {"yes": True, "replay_all": True}),
    (["admin", "dlq", "replay", "--id", "3"], "admin_dlq", "run_replay",
     {"ids", "replay_all", "out", "as_json", "table", "yes", "stdin", "color"}, {"yes": False, "ids": [3]}),
    (["admin", "dlq", "purge", "--replayed", "--yes"], "admin_dlq", "run_purge",
     {"ids", "purge_all", "replayed", "yes", "out", "stdin", "color"}, {"replayed": True, "color": False}),
    (["admin", "transactions", "ack", "--all", "--yes"], "ledger_cmd", "run_ledger_ack",
     {"tx_ids", "ack_all", "out", "yes", "stdin", "color"}, {"yes": True}),
    (["admin", "state", "reset", "--yes"], "admin_meta", "run_reset", {"yes", "out", "stdin", "color"}, {"yes": True}),
    (["admin", "state", "drop", "--yes"], "admin_meta", "run_drop",
     {"yes", "force", "out", "drop_freeze", "drop_shared_canary", "stdin", "color"}, {"yes": True}),
    (["admin", "state", "unfreeze", "--yes", "--reason", "a new migration"], "admin_meta", "run_unfreeze",
     {"yes", "out", "reason", "stdin", "color"}, {"reason": "a new migration"}),
    (["admin", "state", "unfreeze"], "admin_meta", "run_unfreeze", {"yes", "out", "reason", "stdin", "color"},
     {"yes": False, "reason": None}),
    (["status", "--tables", "--verbose"], "admin_mapping", "run_show", {"tables", "out", "as_json", "every", "color"},
     {"every": True, "tables": None}),
    (["status", "--tables", "app.a,app.b", "--json"], "admin_mapping", "run_show",
     {"tables", "out", "as_json", "every", "color"},
     {"every": False, "tables": "app.a,app.b", "as_json": True, "color": False}),
    (["tables", "--all"], "admin_mapping", "run_show", {"tables", "out", "as_json", "every", "color"},
     {"every": True}),
    (["tables", "--table", "app.t"], "admin_mapping", "run_show", {"tables", "out", "as_json", "every", "color"},
     {"every": False, "tables": "app.t"}),
    (["admin", "dlq"], "admin_dlq", "run_list",
     {"status", "table", "limit", "out", "as_json", "raw", "verbose", "color"}, {"status": "pending", "limit": 50}),
    (["admin", "transactions"], "ledger_cmd", "run_ledger_show", {"statuses", "limit", "as_json", "out", "color"},
     {"statuses": ["incomplete"]}),
    (["admin", "checkpoint", "--json"], "admin_checkpoint", "run_show", {"out", "as_json", "verbose"},
     {"as_json": True}),
]


def run_check_as_contracted(cfg: Any, services: Any, *, config_label: str, out: Any, as_json: bool, color: bool,
                            verbose: bool) -> int:
    """§2.6's run_check, which w1-startup writes in the same wave."""
    return 0


def _record_calls(monkeypatch: pytest.MonkeyPatch, module_name: str, function: str
                  ) -> tuple[list[tuple[tuple[Any, ...], dict[str, Any]]], Any]:
    """The calls the handler makes, and the real function (for its signature)."""
    import importlib

    full = f"dsql_fallback_replicator.cli.{module_name}"
    if module_name == "check_cmd":        # another 1b group's module: a fake in sys.modules
        module = types.ModuleType(full)
        monkeypatch.setitem(sys.modules, full, module)
        real: Any = run_check_as_contracted
    else:
        module = importlib.import_module(full)
        real = getattr(module, function)
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def fake(*args: Any, **kwargs: Any) -> int:
        calls.append((args, kwargs))
        return 3

    monkeypatch.setattr(module, function, fake, raising=False)
    return calls, real


CFG = types.SimpleNamespace(target=types.SimpleNamespace(host="app-fallback.cluster-x.rds.amazonaws.com",
                                                         credentials=types.SimpleNamespace(username="dfr_run")),
                            source=types.SimpleNamespace(kinesis_stream_arn="arn:aws:kinesis:r:1:stream/s"))
SERVICES = object()


@pytest.fixture
def loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """The configuration and the services are stand-ins: the handler's calls are what is checked."""
    from dsql_fallback_replicator import services

    monkeypatch.setattr(commands, "load_config_from_args", lambda args: CFG)
    monkeypatch.setattr(services, "default_services", lambda cfg: SERVICES)


@pytest.mark.parametrize(("words", "module", "function", "keywords", "values"), CONTRACTS,
                         ids=[" ".join(c[0]) for c in CONTRACTS])
def test_each_handler_calls_its_target_with_the_contracted_keywords(
        words: list[str], module: str, function: str, keywords: set[str], values: dict[str, Any],
        monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    calls, real = _record_calls(monkeypatch, module, function)
    args = parse_args(["c.yaml", *words])
    assert args.handler(args) == 3              # the target's exit code
    [(positional, kwargs)] = calls
    assert positional == (CFG, SERVICES)
    assert set(kwargs) == keywords
    assert {key: kwargs[key] for key in values} == values
    if "stdin" in kwargs:
        assert kwargs["stdin"] is sys.stdin
    inspect.signature(real).bind(*positional, **kwargs)      # the real function takes them


def test_init_asks_no_question_without_a_terminal_or_with_json(monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    calls, _ = _record_calls(monkeypatch, "init_cmd", "run_init")
    # In a terminal (stdin and stdout, DFR_NO_PROMPT unset: prompt.interactive, D35).
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(sys, "stdout", types.SimpleNamespace(isatty=lambda: True, write=lambda s: None,
                                                             flush=lambda: None))
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    for words, asks in ((["init"], True), (["init", "--json"], False)):
        args = parse_args(["c.yaml", *words])
        args.handler(args)
        assert (calls[-1][1]["options"].ask_migration_complete is commands.ask_migration_complete) is asks


def test_the_setup_forms_get_their_values(monkeypatch: pytest.MonkeyPatch, loaded: None, tmp_path: Path,
                                          capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator import host
    from dsql_fallback_replicator.cli import setup_forms, teardown_cmd

    monkeypatch.setattr(host, "instance_role", lambda: "dfr-host-role")
    monkeypatch.setattr(host, "ec2_instance_id", lambda: "i-0123456789abcdef0")
    real_stream, real_teardown = setup_forms.render_stream, setup_forms.render_teardown
    seen: list[tuple[Any, ...]] = []
    monkeypatch.setattr(setup_forms, "render_stream",
                        lambda cfg, label, *, role, instance_id: seen.append((cfg, label, role, instance_id))
                        or "stream script\n")
    monkeypatch.setattr(setup_forms, "render_teardown",
                        lambda cfg, label, *, record: seen.append((cfg, label, record)) or "teardown script\n")
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path))
    assert main(["c.yaml", "setup", "stream"]) == 0
    assert main(["c.yaml", "setup", "teardown"]) == 0
    record = _record()
    (tmp_path / teardown_cmd.TEARDOWN_RECORD).write_text(json.dumps(teardown_cmd.record_json(record)))
    assert main(["c.yaml", "setup", "teardown"]) == 0
    assert seen == [(CFG, "c.yaml", "dfr-host-role", "i-0123456789abcdef0"), (CFG, "c.yaml", None),
                    (CFG, "c.yaml", record)]
    assert capsys.readouterr().out == "stream script\nteardown script\nteardown script\n"
    for function, keyword in ((real_stream, "role"), (real_teardown, "record")):
        inspect.signature(function).bind(CFG, "c.yaml", **{keyword: None})
        assert inspect.signature(function).parameters[keyword].kind is inspect.Parameter.KEYWORD_ONLY


@pytest.mark.parametrize(("words", "module", "function", "positional", "keywords"), [
    (["config", "check", "-", "--label", "/home/ssm-user/c.yaml", "--json", "--verbose"], "config_cmd", "run_config",
     ("view",), {"config_path": "c.yaml", "file": "-", "label": "/home/ssm-user/c.yaml", "keys": [], "assignments": [],
                 "changed": False, "as_json": True, "by": None, "verbose": True, "if_set": False,
                 "no_color": False}),
    (["config", "--file", "-", "--label", "/home/ssm-user/c.yaml"], "config_cmd", "run_config",
     ("view",), {"config_path": "c.yaml", "file": "-", "label": "/home/ssm-user/c.yaml", "keys": [], "assignments": [],
                 "changed": False, "as_json": False, "by": None, "verbose": False, "if_set": False,
                 "no_color": False}),
    (["config", "show", "target.host", "--changed"], "config_cmd", "run_config", ("view",),
     {"config_path": "c.yaml", "file": None, "label": None, "keys": ["target.host"], "assignments": [], "changed": True,
      "as_json": False, "by": None, "verbose": False, "if_set": False, "no_color": False}),
    (["config", "target.host", "--changed"], "config_cmd", "run_config", ("view",),
     {"config_path": "c.yaml", "file": None, "label": None, "keys": ["target.host"], "assignments": [], "changed": True,
      "as_json": False, "by": None, "verbose": False, "if_set": False, "no_color": False}),
    (["config", "set", "target.host=h", "baseline.start=null", "--by", "setup-clone"], "config_cmd", "run_config",
     ("set",), {"config_path": "c.yaml", "file": None, "label": None, "keys": [],
                "assignments": ["target.host=h", "baseline.start=null"], "changed": False, "as_json": False,
                "by": "setup-clone", "verbose": False, "if_set": False, "no_color": False}),
    (["config", "unset", "target.host"], "config_cmd", "run_config", ("set",),
     {"config_path": "c.yaml", "file": None, "label": None, "keys": [], "assignments": ["target.host="],
      "changed": False, "as_json": False, "by": None, "verbose": False, "if_set": True, "no_color": False}),
    (["config", "set-password", "DFR_TARGET_PASSWORD"], "password_cmd", "run_password_set", ("DFR_TARGET_PASSWORD",),
     {"config_path": "c.yaml", "env_path": "/tmp/dfr-env", "color": False}),
    (["password", "set", "DFR_TARGET_PASSWORD"], "password_cmd", "run_password_set", ("DFR_TARGET_PASSWORD",),
     {"config_path": "c.yaml", "env_path": "/tmp/dfr-env", "color": False}),
    # err_color: stderr's own color decision for the progress lines (CL-1 of the review of 2026-12-08).
    (["service", "restart"], "start_cmd", "run_start", (),
     {"config_path": "c.yaml", "verbose": False, "err_color": False}),
    (["start", "--accept-row-count-mismatch", "--confirm-migration-complete"], "start_cmd", "run_start", (),
     {"config_path": "c.yaml", "verbose": False, "err_color": False}),
    (["stop", "--disable"], "service_cmd", "run_stop", (), {"config_path": "c.yaml", "disable": True}),
    (["disable"], "service_cmd", "run_stop", (), {"config_path": "c.yaml", "disable": True}),
    ([], "next_cmd", "run_next", (),
     {"config_path": "c.yaml", "service": False, "as_json": False, "verbose": False, "color": False}),
    (["--json", "--verbose"], "next_cmd", "run_next", (),
     {"config_path": "c.yaml", "service": False, "as_json": True, "verbose": True, "color": False}),
    (["teardown", "--yes", "--delete-clone"], "teardown_cmd", "run_teardown", (),
     {"config_path": "c.yaml", "yes": True, "delete_clone": True, "color": False}),
    (["teardown"], "teardown_cmd", "run_teardown", (),
     {"config_path": "c.yaml", "yes": False, "delete_clone": False, "color": False}),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_the_commands_that_read_no_configuration_pass_its_path(
        words: list[str], module: str, function: str, positional: tuple[Any, ...], keywords: dict[str, Any],
        monkeypatch: pytest.MonkeyPatch) -> None:
    """config, password, service and teardown never load the configuration first (config check reports
    a bad one): they get its path, and the streams."""
    def refused(args: Any) -> Any:
        raise AssertionError("the configuration was loaded")

    monkeypatch.setattr(commands, "load_config_from_args", refused)
    monkeypatch.setenv("DFR_ENV_FILE", "/tmp/dfr-env")
    calls, real = _record_calls(monkeypatch, module, function)
    args = parse_args(["c.yaml", *words])
    assert args.handler(args) == 3
    [(given, kwargs)] = calls
    assert given == positional
    streams = {"out": sys.stdout, "err": sys.stderr, "stdin": sys.stdin, "environ": None}
    built = {"gate", "options", "probes"}  # the handler's own objects (dfr alone's: the next test)
    assert {k: v for k, v in kwargs.items() if k not in streams and k not in built} == keywords
    if "gate" in kwargs:
        from dsql_fallback_replicator.cli.prompt import Gate

        assert isinstance(kwargs["gate"], Gate) and kwargs["gate"].mode == ("go" if "--yes" in words else "preview")
    for name in set(kwargs) & set(streams):
        assert kwargs[name] is (streams[name] if name != "environ" else os.environ), name
    inspect.signature(real).bind(*given, **kwargs)


@pytest.mark.parametrize(("words", "environ", "module", "function", "keyword", "value"), [
    (["status", "--tables"], {}, "admin_mapping", "run_show", "color", True),
    (["status", "--tables", "--json"], {}, "admin_mapping", "run_show", "color", False),
    (["status", "--tables", "--no-color"], {}, "admin_mapping", "run_show", "color", False),
    (["status", "--tables"], {"NO_COLOR": "1"}, "admin_mapping", "run_show", "color", False),
    (["admin", "dlq", "replay", "--id", "3"], {}, "admin_dlq", "run_replay", "color", True),
    (["admin", "dlq", "replay", "--id", "3", "--json"], {}, "admin_dlq", "run_replay", "color", False),
    (["admin", "dlq", "purge", "--id", "3"], {}, "admin_dlq", "run_purge", "color", True),
    (["admin", "dlq", "purge", "--id", "3", "--no-color"], {}, "admin_dlq", "run_purge", "color", False),
    (["admin", "state", "reset", "--yes"], {}, "admin_meta", "run_reset", "color", True),
    (["admin", "state", "reset", "--yes", "--no-color"], {}, "admin_meta", "run_reset", "color", False),
    (["teardown"], {}, "teardown_cmd", "run_teardown", "color", True),
    ([], {}, "next_cmd", "run_next", "color", True),
    (["--no-color"], {}, "next_cmd", "run_next", "color", False),
    (["config", "show"], {}, "config_cmd", "run_config", "no_color", False),
    (["config", "show", "--no-color"], {}, "config_cmd", "run_config", "no_color", True),
], ids=lambda value: " ".join(value) if isinstance(value, list) else None)
def test_the_handlers_pass_the_terminal_s_color_decision(
        words: list[str], environ: dict[str, str], module: str, function: str, keyword: str, value: bool,
        monkeypatch: pytest.MonkeyPatch, loaded: None) -> None:
    """The color decision is the handler's, for the stream the screen goes to (R-A, R-C and R-D of
    the 2026-12-08 output batch): a terminal paints, NO_COLOR, --no-color and --json do not.
    config gets --no-color itself and decides for the stream it writes to."""
    calls, _ = _record_calls(monkeypatch, module, function)
    terminal = types.SimpleNamespace(isatty=lambda: True, write=lambda s: None, flush=lambda: None)
    monkeypatch.setattr(sys, "stdout", terminal)
    monkeypatch.delenv("NO_COLOR", raising=False)
    for name, setting in environ.items():
        monkeypatch.setenv(name, setting)
    args = parse_args(["c.yaml", *words])
    assert args.handler(args) == 3
    [(_, kwargs)] = calls
    assert kwargs["out"] is terminal and kwargs[keyword] is value


def test_the_configuration_path_without_a_file_is_the_services(monkeypatch: pytest.MonkeyPatch) -> None:
    args = parse_args(["config", "show"])
    assert commands.config_path(args, environ={}) == commands.DEFAULT_CONFIG
    assert commands.config_path(args, environ={"DFR_CONFIG": "/x/rehearsal.yaml"}) == "/x/rehearsal.yaml"


@pytest.mark.parametrize(("words", "overrides"), [([], []), (["--set", "target.port=3307"], ["target.port=3307"]),
                                                  (["--json", "--set", "a.b=1", "--set", "c.d=2"], ["a.b=1", "c.d=2"])])
def test_dfr_alone_reads_the_configuration_with_the_set_overrides(
        words: list[str], overrides: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr --set KEY=VALUE: the next step is judged on the configuration as every reading command
    loads it, the overrides included (they were dropped)."""
    from dsql_fallback_replicator import activity, envfile
    from dsql_fallback_replicator.cli import next_cmd

    calls, _ = _record_calls(monkeypatch, "next_cmd", "run_next")
    loads: list[tuple[str, list[str]]] = []
    cfg = types.SimpleNamespace(observability=types.SimpleNamespace(activity_log=None, activity_log_verbose=False))
    monkeypatch.setattr(commands, "load_config",
                        lambda path, *, environ, overrides: loads.append((path, list(overrides))) or cfg)
    monkeypatch.setattr(envfile, "load", lambda environ: None)
    configured: list[Any] = []
    monkeypatch.setattr(activity, "configure", lambda *a: configured.append(a))
    args = parse_args(["c.yaml", *words])
    assert args.handler(args) == 3
    [(_, kwargs)] = calls
    probes = kwargs["probes"]
    assert probes.load("c.yaml") is cfg and loads == [("c.yaml", overrides)]
    assert configured == [(None, False)]            # the log the loaded configuration names, as before
    defaults = next_cmd.default_probes()
    assert probes.load is not defaults.load and probes.target is defaults.target   # only the load differs


def test_dfr_alone_with_a_wrong_set_says_which_key(
        tmp_path: Path, minimal: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str]) -> None:
    """A --set the file loads without: the key and "set by --set", as every reading command says
    it (exit 2), not the invalid-configuration state, whose dfr config refuses --set and would
    find the file fine. A file that does not load either is that state, as without --set."""
    from dsql_fallback_replicator import activity, envfile

    monkeypatch.setattr(envfile, "load", lambda environ: None)
    monkeypatch.setattr(activity, "configure", lambda *a: None)
    calls, _ = _record_calls(monkeypatch, "next_cmd", "run_next")
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(minimal))
    assert main([str(path), "--set", "target.port=abc"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert "with --set target.port=abc" in err and " is invalid: 1 problem" in " ".join(err.split()) and calls == []
    assert rendered_problems(err, strict_width=True, tolerate=()) == []
    # The problem's own line is the why, --verbose's since the 2026-12-18 skeleton.
    assert main([str(path), "--set", "target.port=abc", "--verbose"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert "set by --set target.port" in err and calls == []
    del minimal["target"]["host"]
    path.write_text(yaml.safe_dump(minimal))
    assert main([str(path), "--set", "target.port=abc"]) == 3       # run_next's, the state it names
    assert len(calls) == 1


@pytest.mark.skipif(os.geteuid() == 0, reason="as root, teardown goes on to read the configuration")
def test_teardown_runs_as_root_through_the_wrapper(monkeypatch: pytest.MonkeyPatch,
                                                   capsys: pytest.CaptureFixture[str]) -> None:
    """3a wrote the stub: not root, it refuses before it reads anything (exit 2). The service's
    file goes through the wrapper; another file (a rehearsal's, S32) is the program's own, run with
    sudo, never ``dfr teardown`` (the benchmark review of 2026-12-09, rank 1, A)."""
    from dsql_fallback_replicator.cli import service_cmd
    from dsql_fallback_replicator.runnable import BINARY

    service = service_cmd.HOST_CONFIG
    monkeypatch.setattr(service_cmd, "HOST_CONFIG", os.path.abspath("c.yaml"))
    assert main(["c.yaml", "teardown"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert "dfr teardown runs systemctl as root" in err and "not available in this build" not in err
    monkeypatch.setattr(service_cmd, "HOST_CONFIG", service)
    assert main(["c.yaml", "teardown"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert err.startswith("error: teardown runs as root: run it with sudo\n")
    block = "sudo " + err.split("\n    sudo ", 1)[1].split("\n  -- to here", 1)[0]
    command = " ".join(line.removesuffix("\\").strip() for line in block.splitlines())
    assert command == (f"sudo DFR_STATE_DIR=/var/lib/dsql-fallback-replicator DFR_ENV_FILE=/etc/dsql-fallback-replicator/"
                       f"env {BINARY} {os.path.abspath('c.yaml')} teardown")
    assert "dfr teardown" not in err and rendered_problems(err) == []


@pytest.mark.parametrize("config", ["/etc/dsql-fallback-replicator/config.yaml",
                                    "/etc/dsql-fallback-replicator/rehearsal.yaml"])
def test_the_admin_shell_hint_pastes_within_76_columns(config: str, monkeypatch: pytest.MonkeyPatch,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    """dfr setup > file on the host: the bootstrap block and the wrapped run line (H15), at the
    commands' indent while that keeps them within 76 columns, else at column 0."""
    from types import SimpleNamespace

    from .runnable_checks import printed_problems

    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    cfg = SimpleNamespace(source=SimpleNamespace(
        kinesis_stream_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"))
    commands._admin_shell_hint(cfg, "clone", config)
    hint = capsys.readouterr().err
    assert hint.startswith("next: [admin shell] run it there, with admin AWS credentials, on")   # CRIT-10
    assert "paste this block" not in hint and hint.index("  -- copy from here") < 160      # 2 lines (V2-10 c)
    assert printed_problems(hint) == []
    assert all(len(line) <= 76 for line in hint.splitlines())
    joined = " ".join(hint.replace(" \\\n", " ").split())
    # The block writes the tools, then ends in ./dfr-run clone…, which gets a fresh copy, shows it
    # and asks (S24; no --local since batch C, benchmark rank 7 (b)).
    assert "./dfr-run clone" in joined and "--local" not in joined
    assert "the block writes the tools, then gets it (no file to copy):" in joined


def test_the_teardown_form_needs_the_host_part_first() -> None:
    """3a wrote the stubs: without the host part's record, the AWS part is refused (exit 2)."""
    from dsql_fallback_replicator.cli import setup_forms

    with pytest.raises(ReplicatorError, match="the host part of the teardown is not done") as caught:
        setup_forms.render_teardown(CFG, "c.yaml", record=None)  # type: ignore[arg-type]
    assert caught.value.exit_code == ExitCode.CONFIG_ERROR


def test_configure_names_the_file_it_writes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """S16: the file the command names (the wrapper's, FILE), else the service's; installed is
    judged from it."""
    from dsql_fallback_replicator import host
    from dsql_fallback_replicator.cli.configure_cmd import ConfigTarget

    monkeypatch.setattr(host, "instance_place", lambda: ("ap-northeast-2", "111122223333"))
    monkeypatch.setattr(host, "ec2_instance_id", lambda: "i-0123456789abcdef0")
    monkeypatch.delenv("DFR_CONFIG", raising=False)
    monkeypatch.setenv("DFR_WRAPPER", "1")
    calls, real = _record_calls(monkeypatch, "configure_cmd", "run_configure")
    monkeypatch.setattr(commands, "DEFAULT_CONFIG", str(tmp_path / "config.yaml"))
    args = parse_args(["configure"])
    args.handler(args)
    rehearsal = tmp_path / "rehearsal.yaml"
    args = parse_args([str(rehearsal), "configure"])
    args.handler(args)
    assert [c[1]["target"] for c in calls] == [ConfigTarget(tmp_path / "config.yaml", True),
                                               ConfigTarget(rehearsal, True)]
    assert calls[0][1]["place"] == ("ap-northeast-2", "111122223333")
    assert calls[0][1]["instance_id"] == "i-0123456789abcdef0" and calls[0][1]["err"] is sys.stderr
    assert calls[0][1]["err_color"] is False          # stderr's own decision (F3): not a terminal here
    inspect.signature(real).bind(*calls[1][0], **calls[1][1])


# ---------------------------------------------------------------- run's other modes, the question, the version


def test_after_the_crash_limit_is_reset_next_is_the_start(monkeypatch: pytest.MonkeyPatch, loaded: None,
                                                          capsys: pytest.CaptureFixture[str]) -> None:
    """The sentinel is gone: next is dfr start on a line of its own, not with the sentinel's reset again."""
    from dsql_fallback_replicator import services

    class Sentinel:
        sentinel_path = Path("/var/lib/dsql-fallback-replicator/crash-loop")
        removed = True

        def detail(self) -> Optional[str]:
            return "3 consecutive fatal exits, the last at 2026-12-01 10:00:00 UTC: boom" if self.removed else None

        def clear(self) -> bool:
            return self.removed

    sentinel = Sentinel()
    monkeypatch.setattr(services, "default_services",
                        lambda cfg: types.SimpleNamespace(sentinel=lambda cfg: sentinel))
    # It shows the stop and asks (S5): --yes, for a script.
    args = parse_args(["c.yaml", "run", "--reset-crash-limit", "--yes"])
    assert args.handler(args) == ExitCode.OK
    out = capsys.readouterr().out
    # One blank line before the screen's first next: (R-D of the 2026-12-08 output batch); a block
    # of one line has no copy markers (R-A).
    # Line 1 in the skeleton's words (the 2026-12-18 redesign): what it did, not the file's path.
    assert out.splitlines() == ["done: the restart stop is cleared", "",
                                "next: [host] start replication again:", "    dfr start"]
    assert rendered_problems(out) == []
    sentinel.removed = False
    assert args.handler(args) == ExitCode.OK
    assert capsys.readouterr().out.splitlines() == ["nothing to do: no restart stop is set"]


@pytest.mark.parametrize(("typed", "answer"), [("yes\n", True), ("y\n", False), ("no\n", False), ("\n", False),
                                               ("", False)])
def test_the_migration_question_names_the_target(typed: str, answer: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdin", io.StringIO(typed))
    monkeypatch.setattr(sys, "stdout", out)
    host = "app-fallback.cluster-c0ffee0c0ffe.ap-northeast-2.rds.amazonaws.com"
    assert commands.ask_migration_complete(host) is answer
    text = out.getvalue()
    assert " ".join(text.split()).startswith(f"Has the migration from Aurora to DSQL finished? (the fallback target "
                                             f"is {host})")
    # Only the word yes confirms it (D35), asked through prompt.preview_then_ask.
    assert "Type yes to confirm that the migration has finished, or press Enter to stop: " in text
    assert ("cancelled: nothing changed (" in text) is not answer          # the cancel line (conventions §4)
    shown = text.split("or press Enter to stop: ", 1)[0]       # the screen until the answer
    assert rendered_problems(shown, strict_width=True, tolerate=()) == []          # 76 columns (S27)
    assert "    connector) applied its last change and is stopped" in shown.splitlines()


def test_version_prints_the_build(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator import version

    # version.text's form since the 2026-12-18 redesign: the commit's 7 hex digits.
    monkeypatch.setattr(version, "text", lambda info=None: "dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)")
    for argv in (["--version"], ["prod.yaml", "--version"]):
        with pytest.raises(SystemExit) as caught:
            main(argv)
        assert caught.value.code == 0
        assert capsys.readouterr().out == "dsql-fallback-replicator 0.1.0 (commit 7f3e2a1)\n"


def test_a_note_from_an_earlier_command_is_not_this_ones(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from dsql_fallback_replicator import activity

    log = tmp_path / "activity.log"

    def show(args: Any) -> int:
        activity.configure(str(log), False)
        return 0

    monkeypatch.setattr(commands, "cmd_transactions_show", show)
    activity.note("left over")
    assert main(["c.yaml", "admin", "transactions", "show"]) == 0
    assert "left over" not in log.read_text()
    activity.configure(None, False)


def test_kinesis_failures_name_their_commands_on_lines_of_their_own() -> None:
    from dsql_fallback_replicator.cli.main import kinesis_failure
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.source.kinesis import KinesisThrottled, KinesisUnavailable, ShardNotFound

    arn = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
    # An outage names no command: the network path is checked, not a policy (E12).
    cases = [(ShardNotFound("Stream dfr-cdc not found", stream_arn=arn, call="ListShards"), 3),
             (ShardNotFound("Shard does not exist", stream_arn=arn, call="GetShardIterator"), 1),
             (KinesisUnavailable("ListShards: timeout", stream_arn=arn, call="ListShards"), 0),
             (KinesisThrottled("ListShards: LimitExceededException", stream_arn=arn, call="ListShards"), 0)]
    server = KinesisUnavailable("ListShards: InternalFailure", stream_arn=arn, call="ListShards")
    server.server = True                    # AWS's side (R3-2): no command either
    cases.append((server, 0))
    for exc, commands_given in cases:
        for run in (False, True):
            err = kinesis_failure(exc, run=run)
            assert len(err.commands) == commands_given, err.action
            assert problems(err.commands) == []
            assert rendered_problems(format_error(err)) == []
            assert "dfr " not in (err.action or ""), err.action
    restarts = "under systemd the replicator is restarted"
    assert restarts in (kinesis_failure(cases[2][0], run=True).action or "")
    assert restarts not in (kinesis_failure(cases[2][0], run=False).action or "")


# ---------------------------------------------------------------- the teardown record (D38)


def _record(**changes: Any) -> Any:
    from dsql_fallback_replicator.cli.teardown_cmd import TeardownRecord

    values: dict[str, Any] = dict(
        host_done_at=datetime(2026, 12, 4, 9, 12, 5, tzinfo=timezone.utc), by="ssm-user", rolled_back=True,
        delete_clone=False, clone="app-fallback", original="app", region="ap-northeast-2",
        kinesis_stream_arn="arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc",
        cdc_stream_id="wxyz2345abcd6789efgh0ijklm", instance_id="i-0123456789abcdef0", role="dfr-host",
        final_reports={"final-status.json": 2, "final-trust-report.json": 1})
    values.update(changes)
    return TeardownRecord(**values)


def test_the_teardown_record_reads_back_what_was_written(tmp_path: Path) -> None:
    from dsql_fallback_replicator.cli import teardown_cmd

    assert teardown_cmd.read_record(tmp_path) is None
    # A clone to delete only without a rollback and with a clone: the host part writes no other (review 2 of F2).
    for record in (_record(), _record(clone=None, original=None, cdc_stream_id=None, instance_id=None, role=None,
                                      rolled_back=False, final_reports={}),
                   _record(cdc_stream_id=None, instance_id=None, role=None, rolled_back=False, delete_clone=True,
                           final_reports={})):
        document = teardown_cmd.record_json(record)
        assert document["host_done_at"] == "2026-12-04T09:12:05Z"
        (tmp_path / teardown_cmd.TEARDOWN_RECORD).write_text(json.dumps(document))
        assert teardown_cmd.read_record(tmp_path) == record
    written = teardown_cmd.record_json(_record())
    for broken in ("{", json.dumps({"by": "x"}), json.dumps({**written, "rolled_back": "no"}),
                   json.dumps({**written, "host_done_at": "2026-12-04T09:12:05"}),
                   json.dumps({**written, "final_reports": {"final-status.json": True}}), json.dumps([written])):
        (tmp_path / teardown_cmd.TEARDOWN_RECORD).write_text(broken)
        with pytest.raises(ReplicatorError, match="is not one this version wrote"):
            teardown_cmd.read_record(tmp_path)
    # A time without a timezone would be written as this host's local time: refused.
    with pytest.raises(ValueError, match="no timezone"):
        teardown_cmd.record_json(_record(host_done_at=datetime(2026, 12, 4, 9, 12, 5)))


def test_unfreeze_without_yes_names_a_command_that_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    """unfreeze --yes is refused without --reason (above): the command its preview names has both.
    Without --yes and a terminal it previews (D14, test_admin_prompts.py), exit 2 (it was 0: the
    benchmark review of 2026-12-09, rank 10)."""
    from types import SimpleNamespace

    from dsql_fallback_replicator.cli import admin_meta
    from dsql_fallback_replicator.meta.lease import LeaseState
    from dsql_fallback_replicator.runnable import Command

    frozen = LeaseState(None, None, None, None, None, 60, 1, datetime(2026, 12, 1, tzinfo=timezone.utc), "dba", "x")
    db = SimpleNamespace(rollback=lambda: None, close=lambda: None)
    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: frozen)
    # The stand-in configuration has no Kinesis ARN to name the target by (test_admin_prompts.py names it).
    monkeypatch.setattr(admin_meta, "named_target", lambda cfg: "app-fallback (ap-northeast-2, account 1)")
    out = io.StringIO()
    services = SimpleNamespace(open_target=lambda cfg, admin=False: db)
    assert admin_meta.run_unfreeze(CFG, services, yes=False, out=out, stdin=io.StringIO()) == 2  # type: ignore[arg-type]
    command = out.getvalue().splitlines()[-1].strip()
    assert command == 'dfr admin state unfreeze --yes --reason "<why you unfreeze>"'
    # The preview's line carries its flag (next: ..., confirmed:, S4).
    assert problems([Command(command, confirmed=True)], tolerate=()) == []
    assert problems([Command("dfr admin state unfreeze --yes")]) != []


def test_config_set_takes_every_kind_of_change_in_one_command(tmp_path: Path) -> None:
    """S17 (s2-config): KEY=VALUE, KEY+=ITEM, KEY-=ITEM and KEY= in one dfr config set."""
    from dsql_fallback_replicator.config.write import parse_assignments

    edits = parse_assignments(["baseline.mode=snapshot", "mapping.exclude_tables+=app.a",
                               "mapping.exclude_tables-=app.b", "observability.log_level="])
    assert [edit.op for edit in edits] == ["set", "add", "remove", "unset"]
