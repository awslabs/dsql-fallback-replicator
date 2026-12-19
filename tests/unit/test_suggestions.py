# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A word that is no command, a mistyped option, the hidden words help and version, and --set
where a command refuses it (the benchmark review of 2026-12-09, items 11 and 13): one offer
under next:, the other close words in why: (with --verbose since the 2026-12-18 skeleton: the
default screen has no why:), nothing ever run in its place."""

from __future__ import annotations

import argparse
from typing import Any

import pytest

from dsql_fallback_replicator.cli import main as cli_main
from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.cli.main import build_parser, main, parse_args, root_help
from dsql_fallback_replicator.exit_codes import ExitCode

from .runnable_checks import rendered_problems

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


@pytest.fixture
def wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("DFR_ACTIVITY", "off")


def _error(argv: list[str], capsys: pytest.CaptureFixture[str], *, code: int = ExitCode.CONFIG_ERROR) -> str:
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == code
    captured = capsys.readouterr()
    assert captured.out == ""
    assert max(len(line) for line in captured.err.splitlines()) <= 76, captured.err
    return captured.err


def _commands(err: str) -> list[str]:
    """The commands under next: (at column 0 since the 2026-12-18 skeleton; at indent 4)."""
    after = err[err.index("\nnext: [host] ") + 1:]
    return [line.strip() for line in after.splitlines() if line.startswith("    ") and line[4] != " "]


# --------------------------------------------------------------------------- the ranking


@pytest.mark.parametrize(("typed", "pick"), [
    ("stastus", ("status",)), ("stat", ("status",)), ("stats", ("status",)), ("logss", ("logs",)),
    ("chek", ("check",)), ("rolback", ("rollback",)), ("restrat", ("start",)), ("verfy", ("verify",)),
    # A word the typed one begins comes first, then a command that only reads, then the closest.
    ("conf", ("config",)), ("st", ("status",)), ("rest", ("start",)),
    # strat is as close to start as to status: the one that only reads is offered, start named.
    ("strat", ("status",)),
    # An old name's offer is its new form.
    ("tabels", ("status", "--tables")), ("actvity", ("logs", "--activity")), ("disabel", ("stop", "--disable")),
    ("pasword", ("config", "set-password", "--help")),
    # admin's leaves by their last word; a destructive one through its --help.
    ("unfreeze", ("admin", "state", "unfreeze", "--help")), ("unfrez", ("admin", "state", "unfreeze", "--help")),
    ("purge", ("admin", "dlq", "purge", "--help")), ("ack", ("admin", "transactions", "ack", "--help")),
    ("export", ("admin", "mapping", "export")), ("dlq", ("admin", "dlq")), ("chekpoint", ("admin", "checkpoint")),
    ("resync", ("admin", "resync", "--help")), ("state", ("admin", "state", "--help")),
    ("admn", ("admin", "--help")), ("teardwn", ("teardown", "--help")), ("shel", ("shell", "--help")),
    # The intents, offered, never run.
    ("hlep", ("--help",)), ("verison", ("--version",)), ("dryrun", ("rollback", "--dry-run")),
    ("dry_run", ("rollback", "--dry-run")), ("DRY-RUN", ("rollback", "--dry-run")),
])
def test_the_offer_is_ranked_so(typed: str, pick: tuple[str, ...]) -> None:
    match = surface.closest(typed, surface.OFFERS)
    assert match is not None and len(match.offers) == 1
    assert match.offers[0].offered == pick


def test_a_close_word_that_changes_something_is_named_in_why(wrapper: None,
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    err = _error([CONFIG, "strat"], capsys)
    assert err.startswith("error: unknown command strat\n\nnext: [host] did you mean:\n") and "why:" not in err
    err = _error([CONFIG, "strat", "--verbose"], capsys)
    assert err.startswith("error: unknown command strat\n  why: also close: start (changes something)")
    assert _commands(err) == ["dfr status"]
    assert rendered_problems(err) == []


def test_a_pick_that_changes_something_says_so(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    assert _error([CONFIG, "restrat"], capsys) == ("error: unknown command restrat\n\n"
                                                    "next: [host] did you mean (it changes something; it asks first):\n"
                                                    "    dfr start\n")
    assert _error([CONFIG, "stastus"], capsys) == "error: unknown command stastus\n\nnext: [host] did you mean:\n" \
                                                  "    dfr status\n"


@pytest.mark.parametrize("typed", ["xyz", "s", "cutback", "snapshot", "cutbak", "snapshots"])
def test_with_nothing_close_the_commands_are_offered(typed: str, wrapper: None,
                                                     capsys: pytest.CaptureFixture[str]) -> None:
    """D106: snapshot and cutback stay unmapped."""
    assert surface.closest(typed, surface.OFFERS) is None
    assert _error([CONFIG, typed], capsys) == (f"error: unknown command {typed}\n\nnext: [host] see the commands:\n"
                                               "    dfr --help\n")


def test_run_is_never_offered() -> None:
    """systemd's run is named in why: (an intent's other command), never offered under next:."""
    assert not [offer for offer in (*surface.OFFERS, *surface.ADMIN_OFFERS) if offer.words[:1] == ("run",)]
    for typed in ("rn", "runn", "rnu", "service", "servce"):
        match = surface.closest(typed, surface.OFFERS)
        assert match is None or all(offer.words[:1] != ("run",) for offer in (*match.offers, *match.others)), typed


def test_every_write_under_admin_is_offered_through_its_help() -> None:
    for offer in (*surface.OFFERS, *surface.ADMIN_OFFERS):
        if offer.words[:1] == ("admin",) and offer.changes:
            assert offer.offered[-1] == "--help", offer


# --------------------------------------------------------------------------- admin's words


def test_a_word_of_two_groups_names_both(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    next_ = "next: [host] see the runbook's commands before you run one:\n    dfr admin --help\n"
    assert _error([CONFIG, "reset"], capsys) == f"error: unknown command reset\n\n{next_}"
    err = _error([CONFIG, "reset", "--verbose"], capsys)
    assert err == ("error: unknown command reset\n"
                   "  why: reset is an action of 2 admin groups:\n"
                   "       admin checkpoint reset: move the shards' checkpoints\n"
                   "       admin state reset: delete all replication state\n\n"
                   f"{next_}")
    assert rendered_problems(err) == []


@pytest.mark.parametrize("argv", [["unfreeze"], ["admin", "unfreeze"]])
def test_an_action_without_its_group_gets_its_group(argv: list[str], wrapper: None,
                                                    capsys: pytest.CaptureFixture[str]) -> None:
    next_ = "next: [host] see what it changes before you run it:\n    dfr admin state unfreeze --help\n"
    assert _error([CONFIG, *argv], capsys) == f"error: unknown command {' '.join(argv)}\n\n{next_}"
    err = _error([CONFIG, *argv, "--verbose"], capsys)
    assert err == (f"error: unknown command {' '.join(argv)}\n"
                   "  why: unfreeze is under admin state: lift the rollback freeze\n\n"
                   f"{next_}")


@pytest.mark.parametrize("typed", ["freeze", "unfrez"])
def test_a_close_word_is_said_as_the_closest(typed: str, wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """``dfr freeze`` read as a fact about the opposite action, worded as for the exact word (the
    review of the safety batch, W7): a word that is no exact one is the closest, said so."""
    next_ = "next: [host] see what it changes before you run it:\n    dfr admin state unfreeze --help\n"
    assert _error([CONFIG, typed], capsys) == f"error: unknown command {typed}\n\n{next_}"
    err = _error([CONFIG, typed, "--verbose"], capsys)
    assert err == (f"error: unknown command {typed}\n"
                   "  why: the closest word is unfreeze, which is under admin state: lift the\n"
                   "       rollback freeze\n\n"
                   f"{next_}")
    assert rendered_problems(err) == []


@pytest.mark.parametrize(("word", "offered", "note"), [
    ("init", "dfr init", "did you mean (it changes something; it asks first)"),
    ("status", "dfr status", "did you mean"),
    ("teardown", "dfr teardown --help", "see what it changes before you run it"),
])
def test_a_top_level_word_under_admin_is_not_under_admin(word: str, offered: str, note: str, wrapper: None,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    assert _error([CONFIG, "admin", word], capsys) == f"error: {word} is not under admin\n\nnext: [host] {note}:\n" \
                                                      f"    {offered}\n"


def test_a_mistyped_group_or_action_keeps_the_usage_error(wrapper: None,
                                                          capsys: pytest.CaptureFixture[str]) -> None:
    err = _error([CONFIG, "admin", "dlqq", "list"], capsys)
    assert err.startswith("usage: dfr admin ") and "error: argument GROUP: invalid choice: 'dlqq'" in err
    assert _commands(err) == ["dfr admin dlq"]
    err = _error([CONFIG, "admin", "state", "unfreez"], capsys)
    assert err.startswith("usage: dfr admin state ") and "invalid choice: 'unfreez'" in err
    assert _commands(err) == ["dfr admin state unfreeze --help"]
    # Under a noun that lists alone, the action is a word the listing does not take.
    err = _error([CONFIG, "admin", "dlq", "replya"], capsys)
    assert "unrecognized arguments: replya" in err and _commands(err) == ["dfr admin dlq replay --help"]
    assert "is under" not in err


@pytest.mark.parametrize(("argv", "what", "lines", "note"), [
    (["admin"], "admin needs a group", ["resync: make tables equal to DSQL (overwrites the target)",
                                        "state: unfreeze, reset, drop"], "see what each does"),
    (["admin", "state"], "admin state needs an action", ["unfreeze: lift the rollback freeze",
                                                          "reset: delete all replication state",
                                                          "drop: drop _dfr_meta and the DSQL canary"],
     "see how to run each"),
])
def test_a_bare_group_lists_its_actions(argv: list[str], what: str, lines: list[str], note: str, wrapper: None,
                                        capsys: pytest.CaptureFixture[str]) -> None:
    err = _error([CONFIG, *argv], capsys)
    assert f"\nerror: {what}\n\nnext: [host] {note}:\n    dfr {' '.join(argv)} --help\n" in err
    err = _error([CONFIG, *argv, "--verbose"], capsys)
    assert f"\nerror: {what}\n  why: " in err
    assert all(f" {line}\n" in err for line in lines), err
    assert f"\nnext: [host] {note}:\n    dfr {' '.join(argv)} --help\n" in err
    assert rendered_problems(err) == []


# --------------------------------------------------------------------------- the intents


def test_dryrun_names_both_dry_runs(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    for argv in (["dryrun"], ["dry_run"]):
        assert _error([CONFIG, *argv], capsys) == (f"error: unknown command {argv[0]}\n\n"
                                                   "next: [host] did you mean:\n    dfr rollback --dry-run\n")
        err = _error([CONFIG, *argv, "--verbose"], capsys)
        assert err == (f"error: unknown command {argv[0]}\n"
                       "  why: also: dfr run --dry-run reads real CDC records and writes nothing\n\n"
                       "next: [host] did you mean:\n    dfr rollback --dry-run\n")
    # As an option at the root: the usage error, with the intent's offer.
    err = _error([CONFIG, "--dry-run", "--verbose"], capsys)
    assert "error: unrecognized arguments: --dry-run\n  why: also: dfr run --dry-run" in err
    assert _commands(err) == ["dfr rollback --dry-run"]


# --------------------------------------------------------------------------- options


@pytest.mark.parametrize(("argv", "option", "code"), [
    (["rollback", "--dry_run"], "--dry-run", ExitCode.CONFIG_ERROR),
    (["rollback", "--dryrun"], "--dry-run", ExitCode.CONFIG_ERROR),
    (["status", "--tabels"], "--tables", 3),
    (["status", "--verb"], "--verbose", 3),
    (["logs", "--activty"], "--activity", ExitCode.CONFIG_ERROR),
    (["admin", "dlq", "list", "--raww"], "--raw", ExitCode.CONFIG_ERROR),
    (["config", "--chnaged"], "--changed", ExitCode.CONFIG_ERROR),
])
def test_a_mistyped_option_is_named_never_rebuilt(argv: list[str], option: str, code: int, wrapper: None,
                                                  capsys: pytest.CaptureFixture[str]) -> None:
    assert "why:" not in _error([CONFIG, *argv], capsys, code=code)
    err = _error([CONFIG, *argv, "--verbose"], capsys, code=code)
    assert f"  why: a similar option exists: {option}\n" in err
    words = [word for word in argv if not word.startswith("-")]
    if words[-1] == "list":
        words.pop()                # the hidden listing action is its noun's
    assert _commands(err) == [f"dfr {' '.join(words)} --help"]          # its help, not the command again
    assert rendered_problems(err) == []


def test_a_hidden_option_and_a_short_word_get_no_option(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    err = _error([CONFIG, "status", "--a"], capsys, code=3)
    assert "similar option" not in err
    # A hidden option is offered nowhere (S26): --chunk-rows works and is listed in no help.
    assert cli_main.similar_option("--chunk-row", _parser("verify")) is None
    # --json is listed in each help that takes it (batch D, other4), so a typo of it is named.
    assert cli_main.similar_option("--jsn", _parser("status")) == "--json"
    assert cli_main.similar_option("--verbose=1", _parser("status")) == "--verbose"


def _parser(*path: str) -> argparse.ArgumentParser:
    parser: argparse.ArgumentParser = build_parser()
    for word in path:
        sub = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
        parser = sub.choices[word]
    return parser


def test_options_are_never_abbreviated() -> None:
    with pytest.raises(SystemExit):
        parse_args([CONFIG, "status", "--verb"])


# --------------------------------------------------------------------------- the hidden words


def test_help_and_version_are_hidden_words(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """dfr help [CMD ...] is that command's --help, dfr version is --version; neither is listed (S26)."""
    def printed(argv: list[str]) -> str:
        with pytest.raises(SystemExit) as caught:
            main([CONFIG, *argv])
        assert caught.value.code == 0
        return capsys.readouterr().out

    assert printed(["help"]) == printed(["--help"])
    assert printed(["help", "status"]) == printed(["status", "--help"])
    assert printed(["help", "admin", "state"]) == printed(["admin", "state", "--help"])
    assert printed(["version"]) == printed(["--version"])
    assert "\n  help " not in root_help() and "\n  version " not in root_help()


def test_the_root_help_names_the_guides() -> None:
    assert "Guides and runbook, on the host: /opt/dsql-fallback-replicator/docs" in root_help()


# --------------------------------------------------------------------------- off the host


def test_off_the_host_an_offer_is_the_program_s_own_command(monkeypatch: pytest.MonkeyPatch,
                                                           capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("DFR_WRAPPER", raising=False)
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    assert _commands(_error(["stastus"], capsys)) == ["dsql-fallback-replicator status"]
    assert _commands(_error(["prod.yaml", "stastus"], capsys)) == ["dsql-fallback-replicator prod.yaml status"]
    assert _commands(_error(["prod.yaml", "admin", "unfreeze"], capsys)) == [
        "dsql-fallback-replicator prod.yaml admin state unfreeze --help"]
    err = _error(["dryrun", "--verbose"], capsys)
    assert "also: dsql-fallback-replicator run --dry-run" in err
    assert _commands(err) == ["dsql-fallback-replicator rollback --dry-run"]
    # The intent's other command is built as the offer is, after the file typed (the review of the
    # safety batch, W12), with the root's usage error too.
    for typed in (["prod.yaml", "dryrun"], ["prod.yaml", "--dry-run"]):
        err = _error([*typed, "--verbose"], capsys)
        flat = " ".join(err.split())
        assert "also: dsql-fallback-replicator prod.yaml run --dry-run reads real CDC records" in flat, err
        assert _commands(err) == ["dsql-fallback-replicator prod.yaml rollback --dry-run"], err


@pytest.mark.parametrize("typed", ["stat", "strat", "reset", "unfreeze", "dryrun", "pasword", "tabels", "xyz",
                                   "replay", "teardwn", "admn", "hlep"])
def test_every_offer_runs_as_printed(typed: str, wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    err = _error([CONFIG, typed], capsys)
    assert len(_commands(err)) == 1
    assert rendered_problems(err) == []


# --------------------------------------------------------------------------- --set


@pytest.mark.parametrize("leaf", [leaf for leaf in surface.LEAVES if leaf.path], ids=lambda leaf: " ".join(leaf.path))
def test_a_command_lists_set_only_where_it_takes_it(leaf: surface.Leaf, wrapper: None) -> None:
    path = ("config", "view") if leaf.path == ("config",) else leaf.path
    text = _parser(*path).format_help()
    assert ("--set KEY=VALUE" in text) == leaf.takes_set, leaf.path


@pytest.mark.parametrize("words", [["status"], ["check"], ["admin", "dlq"], ["rollback", "--dry-run"]])
def test_a_command_that_takes_set_parses_it(words: list[str]) -> None:
    assert parse_args([CONFIG, *words, "--set", "a.b=1"]).overrides == ["a.b=1"]
    assert parse_args([CONFIG, "--set", "a.b=1", *words]).overrides == ["a.b=1"]
    # After shell target the words are psql's: before it, --set is the shell's.
    assert parse_args([CONFIG, "--set", "a.b=1", "shell", "target"]).overrides == ["a.b=1"]


@pytest.mark.parametrize(("argv", "interactive", "refused"), [
    (["rollback", "--dry-run"], True, False), (["rollback"], False, False), (["rollback"], True, True),
    (["rollback", "--apply", "--reason", "x"], False, True), (["rollback", "--dry-run", "--verify"], False, True),
    (["status"], True, False), (["admin", "dlq"], False, False), (["start"], False, True),
])
def test_rollback_takes_set_for_its_dry_run_only(argv: list[str], interactive: bool, refused: bool) -> None:
    args = parse_args([CONFIG, "--set", "a.b=1", *argv])
    assert (cli_main.refused_set(args, interactive=interactive) is not None) == refused


def test_a_read_command_says_the_value_is_its_alone() -> None:
    assert cli_main.set_note(["concurrency.workers=2"]) == (
        "with --set concurrency.workers=2 (this command only; the service runs\n  without it)")
    assert "hunter2" not in cli_main.set_note(["target.password=hunter2"])


def test_the_set_note_is_printed_above_a_read_command(wrapper: None, monkeypatch: pytest.MonkeyPatch,
                                                      capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "cmd_status", lambda args: 0)
    assert main([CONFIG, "status", "--set", "concurrency.workers=2"]) == 0
    assert capsys.readouterr().err.startswith("with --set concurrency.workers=2 (this command only; ")
    monkeypatch.setattr(commands, "cmd_init", lambda args: 0)
    assert main([CONFIG, "--set", "concurrency.workers=2", "init"]) == ExitCode.CONFIG_ERROR
    err = capsys.readouterr().err
    assert err.startswith("error: --set does not apply to init\n") and "with --set" not in err


def test_the_rollback_s_dry_run_gets_the_set_values_redacted(wrapper: None, monkeypatch: pytest.MonkeyPatch,
                                                           capsys: pytest.CaptureFixture[str]) -> None:
    """cmd_rollback hands the dry run its --set values, redacted, for its verdict and its row (the
    review of the safety batch, W13)."""
    from dsql_fallback_replicator import services
    from dsql_fallback_replicator.cli import commands, cutback_cmd

    seen: list[Any] = []
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: object())
    monkeypatch.setattr(services, "default_services", lambda cfg: object())
    monkeypatch.setattr(cutback_cmd, "run_cutback", lambda cfg, found, **kw: seen.append(kw["options"]) or 0)
    assert main([CONFIG, "rollback", "--dry-run", "--set", "rollback.lag_threshold_seconds=86400",
                 "--set", "target.password=hunter2"]) == 0
    [options] = seen
    assert options.mode == "dry-run" and options.overrides[0] == "rollback.lag_threshold_seconds=86400"
    assert len(options.overrides) == 2 and "hunter2" not in " ".join(options.overrides)
    assert capsys.readouterr().err.startswith("with --set rollback.lag_threshold_seconds=86400")


def test_a_value_that_is_not_key_value_gets_no_note_first(wrapper: None, monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    """The note said the value held, then the configuration refused it (``dfr --set start``; the
    review of the safety batch, W9): a value that is not KEY=VALUE gets no note, and the command
    refuses it as before."""
    from dsql_fallback_replicator.cli import commands
    from dsql_fallback_replicator.config.layers import override_refusal

    monkeypatch.setattr(commands, "cmd_status", lambda args: 0)
    for words in (["status", "--set", "start"], ["--set", "=1", "status"], ["status", "--set", "a.b=1", "--set", "x"]):
        assert main([CONFIG, *words]) == 0
        assert "with --set" not in capsys.readouterr().err, words
    assert override_refusal("start") is not None and override_refusal("a.b=") is None
    assert override_refusal("start").what == "--set value 'start' is not KEY=VALUE"
