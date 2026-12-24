# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The help and the usage errors name what an operator types (H24, S26).

Under the wrapper (``DFR_WRAPPER=1``) the program calls itself ``dfr``. ``dfr --help`` lists the
commands that only read, then the changes of a normal day; ``dfr admin --help`` every other one as
it is typed, the runbook's groups and the machine's commands. Every help screen fits 76 columns.
``--chunk-rows``, ``--label``, ``--foreground``, ``--for-start``, ``--expect``, ``--again`` and
``--topic`` work and are listed nowhere. An unknown command gets the closest one.

Batch D (other4, other9 and other27 of the 2026-12-09 CLI benchmark; STYLE rules 42 and 43):
``--json`` is listed in each help that takes it; each help's last group is ``common options:``,
one line each; status, check, verify, rollback and start end with their exit codes, as the
runbook's Exit codes give them; the three values whose form is not plain have an example, which
the parser takes.
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Iterator
from typing import Any

import pytest

from dsql_fallback_replicator.cli import commands, surface
from dsql_fallback_replicator.cli.main import (CHANGE_HELP, EXAMPLES, EXITS, JSON_HELP, READ_ONLY_HELP, build_parser,
                                                main, parse_args)
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode

from .runnable_checks import rendered_problems

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
HIDDEN = ("--chunk-rows", "--label", "--foreground", "--for-start", "--expect", "--again", "--if-set",
          "--drill", "--topic")

ROOT_HELP = """\
usage: dfr [COMMAND] [options]

dfr alone says what to do next on this host, and changes nothing.

These only read, and change nothing:
  status     Is it safe to roll back now? --watch follows it.
  check      Would replication start now? init's checks too.
  logs       The service's log (-f, --errors); --activity: who ran what.
  config     The configuration as the replicator reads it, checked.

This reads by default, and does not enforce it:
  shell      SQL on the target or DSQL; reads (not enforced) unless --write.

These change something. Each shows what it changes and asks for a
word; scripts give --yes:
  start      Prepare if needed, check, then start (or restart) it.
  stop       Stop replication (--disable: also at boot).
  rollback   Roll back to the target; --dry-run rehearses it.

Setup (configure, init, verify, teardown) and the runbook's commands:
    dfr admin --help

Guides and runbook, on the host: /opt/dsql-fallback-replicator/docs

options:
  --config NAME      First word only: a rehearsal's file,
                     /etc/dsql-fallback-replicator/NAME.yaml, in place of
                     the service's (runbook, Rehearsal before the cut over).
  --version          Name the build: version and commit; with --verbose,
                     also its parts, for a bug report.
  --verbose, -v      With no command: also what it read.
  --json             With no command: one JSON document on standard output
                     (runbook, JSON documents).

common options:
  -h, --help         Show this help.
  --debug            Stack traces, and each AWS and database call.
  --no-color         No color; NO_COLOR=1 does the same.
  --set KEY=VALUE    Use VALUE for KEY in this command only.
"""

ADMIN_HELP = """\
usage: dfr admin GROUP [ACTION] [options]

Setup and maintenance (each asks before it changes anything):
  dfr configure        Write the configuration from a few questions.
  dfr config set       Change values: KEY=VALUE, KEY+=ITEM, KEY-=ITEM,
                       KEY= (take it out).
  dfr config set-password NAME
                       Store a password in the service's env file.
  dfr init             Check everything and prepare the target.
  dfr verify           Compare tables with DSQL now; records the result.
  dfr teardown         Take the fallback down: the host, then AWS.

Runbook (when dfr status or the runbook says so):
  dfr admin resync     Make tables equal to DSQL (overwrites the target).
  dfr admin checkpoint The shards' checkpoints; reset, replay.
  dfr admin mapping    refresh, export.
  dfr admin dlq        The dead letters; replay, purge.
  dfr admin state      unfreeze, reset, drop.
  dfr admin transactions
                       Incomplete transactions; ack.

For scripts and the admin shell:
  dfr setup [FORM]     Print an admin-shell script (dfr-run gets it).
  dfr run              The service itself (systemd); --check, --dry-run.
                       Exit 3: restarts stopped after repeated crashes
                       (dfr start clears the stop).

Marks: ✓ passed   ! needs a look   ✗ blocks   · a note
Every command takes --debug, --no-color and -h. Those that only
read (not logs, config or setup), run, and rollback --dry-run also
take --set KEY=VALUE, for that command only: dfr config set
changes a value for the service.
Without a terminal a change only previews, unless --yes is given:
exit 2, nothing changed. A word not typed at its question: exit 0.

exit codes:
  0  success
  1  a runtime failure, or a check said no
  2  a usage or configuration error, a change only previewed, or sudo
     would not run it (3 for status, check and dfr alone)
  3  cannot tell; a bug in dfr where 1 is an answer (verify, the dry
     run, status, dfr alone)
  4  frozen (after a rollback)
  status: 0 READY  1 DEGRADED  2 BROKEN  3 unavailable  4 FROZEN
"""


@pytest.fixture
def wrapper(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")


def _help(argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == 0
    return capsys.readouterr().out


def _section(text: str, title: str) -> list[str]:
    """The entries' names under ``title``, up to the next empty line."""
    lines = text.split(f"\n{title}\n", 1)[1].split("\n\n", 1)[0].splitlines()
    return [line.split()[0] for line in lines if re.match(r"  \S", line)]


def test_dfr_help_is_the_designs(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    out = _help([CONFIG, "--help"], capsys)
    assert out == ROOT_HELP
    assert _section(out, "These only read, and change nothing:") == list(READ_ONLY_HELP)
    assert [surface.find((name,)).cls for name in READ_ONLY_HELP] == ["read-only"] * 4
    # The SQL shell in a group of its own: it reads by default, not enforced (D-UX-6).
    assert _section(out, "This reads by default, and does not enforce it:") == ["shell"]
    assert [surface.find((name,)).cls for name in CHANGE_HELP] == ["write"] * 3


def test_dfr_admin_help_is_the_designs(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    out = _help([CONFIG, "admin", "--help"], capsys)
    assert out == ADMIN_HELP
    # The commands of dfr --help are not repeated here.
    for name in ("status", "check", "logs", "shell", "start", "stop", "rollback"):
        assert f"  dfr {name} " not in out


def test_the_admin_helps_preview_exits_are_the_commands_own() -> None:
    """The sentence says every change previews with exit 2: it named teardown and most dfr admin
    commands as 0 (S5; the review of K1, HELP-2), which the benchmark review of 2026-12-09 (rank
    10) ended. A leaf that previews with another code changes it."""
    writes = [leaf for leaf in surface.LEAVES if leaf.cls == "write"]
    assert writes and all(leaf.previewed_exit == 2 for leaf in writes)
    sentence = " ".join(ADMIN_HELP.split())
    assert ("Without a terminal a change only previews, unless --yes is given: exit 2, nothing changed. A word not "
            "typed at its question: exit 0.") in sentence
    assert "0 for teardown" not in sentence


def test_the_admin_helps_set_sentence_names_the_commands_that_take_it() -> None:
    """The sentence is the registry's (surface.Leaf.takes_set, surface.takes_set): it said "those
    that only read, and rollback --dry-run", which logs, config and setup refuse, and left out
    run, which takes it (the review of the safety batch, R1 and W5). Each command it names is
    parsed as named, and the parser's refusal agrees."""
    from dsql_fallback_replicator.cli.main import refused_set

    sentence = " ".join(ADMIN_HELP.split())
    found = re.search(r"Those that only read \(not (.*?)\), (.*?) also take --set KEY=VALUE, for that command "
                      r"only", sentence)
    assert found is not None, sentence
    refused = re.split(r", | or ", found.group(1))
    taken = re.split(r", and |, | and ", found.group(2))
    readers = [leaf for leaf in surface.LEAVES if leaf.path and leaf.cls == "read-only"]
    assert refused == [" ".join(leaf.path) for leaf in readers if not leaf.takes_set] == ["logs", "config", "setup"]
    assert taken == ["run", "rollback --dry-run"]
    assert [leaf.path for leaf in surface.LEAVES if leaf.cls != "read-only" and leaf.takes_set] == [("rollback",),
                                                                                                   ("run",)]

    def refuses(*words: str) -> bool:
        return refused_set(parse_args([CONFIG, "--set", "a.b=1", *words]), interactive=False) is not None

    assert all(refuses(*name.split()) for name in refused)
    assert not any(refuses(*name.split()) for name in taken)
    assert not any(refuses(*leaf.path) for leaf in readers if leaf.takes_set and leaf.path != ("shell",))
    assert not refuses("shell", "target")


def test_the_parser_has_the_15_top_level_commands() -> None:
    """13 for operators and 2 for the machine (§2.7); the old names are aliases, not commands."""
    parser = build_parser()
    action = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    assert list(action.choices) == ["status", "check", "logs", "config", "shell", "configure", "init", "start",
                                    "stop", "verify", "rollback", "teardown", "setup", "run", "admin"]
    assert set(action.choices) == {*commands.DAILY_COMMANDS, "admin"}


@pytest.mark.parametrize("argv", [["--help"], ["admin", "--help"]])
def test_the_two_helps_fit_in_76_columns(argv: list[str], capsys: pytest.CaptureFixture[str],
                                         monkeypatch: pytest.MonkeyPatch) -> None:
    for wrapped in ("1", "0"):
        monkeypatch.setenv("DFR_WRAPPER", wrapped)
        out = _help([CONFIG, *argv], capsys)
        assert max(len(line) for line in out.splitlines()) <= 76, out


def _parsers(parser: argparse.ArgumentParser) -> Iterator[argparse.ArgumentParser]:
    yield parser
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for child in dict.fromkeys(action.choices.values()):
                yield from _parsers(child)


@pytest.mark.parametrize("wrapped", ["1", "0"])
def test_the_hidden_options_are_in_no_help(wrapped: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", wrapped)
    seen = 0
    for parser in _parsers(build_parser()):
        text = parser.format_help()
        seen += 1
        for option in HIDDEN:
            assert option not in text, (parser.prog, option)
    assert seen > 30


@pytest.mark.parametrize("wrapped", ["1", "0"])
def test_every_commands_help_fits_76_columns(wrapped: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", wrapped)
    for parser in _parsers(build_parser()):
        text = parser.format_help()
        assert max(len(line) for line in text.splitlines()) <= 76, (parser.prog, text)


@pytest.mark.parametrize(("words", "dest", "value"), [
    (["status", "--json"], "as_json", True), (["init", "--json"], "as_json", True),
    (["run", "--check", "--json"], "as_json", True), (["rollback", "--json"], "as_json", True),
    (["status", "--tables", "--json"], "as_json", True), (["admin", "dlq", "--json"], "as_json", True),
    (["tables", "--json"], "as_json", True), (["admin", "dlq", "list", "--json"], "as_json", True),
    (["check", "--json", "--for-start"], "for_start", True), (["check", "--again", "start"], "again", "start"),
    (["init", "--yes", "--json", "--expect", "0123456789abcdef"], "expect", "0123456789abcdef"),
    (["init", "--again", "start"], "again", "start"), (["config", "set", "--if-set", "a.b="], "if_set", True),
    (["verify", "--chunk-rows", "500"], "chunk_rows", 500), (["rollback", "--chunk-rows", "500"], "chunk_rows", 500),
    (["admin", "resync", "--all", "--chunk-rows", "500"], "chunk_rows", 500),
    (["admin", "resync", "--all", "--foreground"], "foreground", True),
    (["config", "check", "-", "--label", "/home/ssm-user/c.yaml"], "label", "/home/ssm-user/c.yaml"),
    (["config", "--file", "-", "--label", "/home/ssm-user/c.yaml"], "label", "/home/ssm-user/c.yaml"),
])
def test_the_hidden_options_still_work(words: list[str], dest: str, value: object) -> None:
    assert getattr(parse_args([CONFIG, *words]), dest) == value


# The whole screen of each (the benchmark review of 2026-12-09, item 13): one offer, a read-only
# command first, and a note when the offer changes something. Since the 2026-12-18 redesign the
# other close words are left out (the screen shows the one offer) and next: is the skeleton's,
# at column 0 with where to run it; verify no longer asks before it compares.
_CHANGES = "did you mean (it changes something; it asks first)"


@pytest.mark.parametrize(("typed", "screen"), [
    ("stastus", "error: unknown command stastus\n\nnext: [host] did you mean:\n    dfr status\n"),
    ("stats", "error: unknown command stats\n\nnext: [host] did you mean:\n    dfr status\n"),
    ("rolback", f"error: unknown command rolback\n\nnext: [host] {_CHANGES}:\n    dfr rollback\n"),
    ("strat", "error: unknown command strat\n\nnext: [host] did you mean:\n    dfr status\n"),
    ("logss", "error: unknown command logss\n\nnext: [host] did you mean:\n    dfr logs\n"),
    ("verfy", "error: unknown command verfy\n\nnext: [host] did you mean (it changes something):\n"
              "    dfr verify\n"),
    ("xyz", "error: unknown command xyz\n\nnext: [host] see the commands:\n    dfr --help\n"),
    ("snapshot", "error: unknown command snapshot\n\nnext: [host] see the commands:\n    dfr --help\n")])
def test_an_unknown_command_gets_the_closest_one(typed: str, screen: str, wrapper: None,
                                                 capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        main([CONFIG, typed])
    assert caught.value.code == ExitCode.CONFIG_ERROR
    captured = capsys.readouterr()
    assert captured.err == screen
    assert captured.out == ""
    assert rendered_problems(captured.err) == []


def test_an_unknown_command_is_named_with_or_without_the_wrapper(monkeypatch: pytest.MonkeyPatch,
                                                                 capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("DFR_WRAPPER", raising=False)
    for argv in (["stastus"], ["prod.yaml", "stastus"]):
        with pytest.raises(SystemExit) as caught:
            main(argv)
        assert caught.value.code == ExitCode.CONFIG_ERROR
        assert capsys.readouterr().err.startswith("error: unknown command stastus\n\nnext: [host] did you mean:\n")


def test_other_usage_errors_stay_argparses(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """A wrong group or option is argparse's message, with dfr's usage line."""
    for words, says in ((["admin", "dlqq", "list"], "invalid choice: 'dlqq'"),
                        (["status", "--verb"], "unrecognized arguments: --verb"),
                        (["setup", "alarms"], "invalid choice: 'alarms'")):
        with pytest.raises(SystemExit) as caught:
            main([CONFIG, *words])
        # status's usage errors exit 3, "status unavailable", never a verdict code (F97, §3.12).
        assert caught.value.code == (StatusExitCode.UNAVAILABLE if words[0] == "status" else ExitCode.CONFIG_ERROR)
        err = capsys.readouterr().err
        assert says in err and err.startswith("usage: dfr "), err


@pytest.mark.parametrize(("wrapped", "usage", "verify"), [
    ("1", "usage: dfr [COMMAND] [options]", "usage: dfr verify "),
    ("0", "usage: dsql-fallback-replicator [CONFIG.yaml] [COMMAND] [options]",
     "usage: dsql-fallback-replicator [CONFIG.yaml] verify "),
    ("", "usage: dsql-fallback-replicator [CONFIG.yaml] [COMMAND] [options]",
     "usage: dsql-fallback-replicator [CONFIG.yaml] verify "),
])
def test_the_program_calls_itself_dfr_only_under_the_wrapper(wrapped: str, usage: str, verify: str,
                                                             monkeypatch: pytest.MonkeyPatch,
                                                             capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DFR_WRAPPER", wrapped)
    assert _help([CONFIG, "--help"], capsys).splitlines()[0] == usage
    assert _help([CONFIG, "verify", "--help"], capsys).startswith(verify.rstrip())
    with pytest.raises(SystemExit):
        main([CONFIG, "--verb"])                             # a usage error: the usage line, then the error
    assert capsys.readouterr().err.startswith(usage)
    admin = _help([CONFIG, "admin", "--help"], capsys).splitlines()[0]
    assert admin == ("usage: dfr admin GROUP [ACTION] [options]" if wrapped == "1"
                     else "usage: dsql-fallback-replicator [CONFIG.yaml] admin GROUP [ACTION] [options]")


def test_without_the_wrapper_the_help_says_where_the_file_goes(monkeypatch: pytest.MonkeyPatch,
                                                               capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("DFR_WRAPPER", raising=False)
    out = _help(["--help"], capsys)
    assert "  dsql-fallback-replicator prod.yaml status\n" in out and "$DFR_CONFIG" in out
    assert _section(out, "These only read, and change nothing:") == list(READ_ONLY_HELP)
    assert out.startswith("usage: dsql-fallback-replicator [CONFIG.yaml] [COMMAND] [options]\n")


def test_logs_given_to_the_program_says_where_the_journal_is_read(monkeypatch: pytest.MonkeyPatch,
                                                                 capsys: pytest.CaptureFixture[str]) -> None:
    """The journal is the wrapper's (journalctl as root); the program reads only the activity log.
    start, stop and logs are the program's commands now: no "a command of the wrapper" error. G09
    of the 2026-12-18 redesign: the error skeleton, the command to run and where."""
    monkeypatch.delenv("DFR_WRAPPER", raising=False)
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    assert main(["prod.yaml", "logs", "-f"]) == ExitCode.CONFIG_ERROR
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err == ("error: the service's log is read by the installed dfr on the replicator host\n"
                            "\n"
                            "next: [host] run the installed dfr:\n"
                            "    dfr logs\n")
    for verb in ("start", "stop"):
        assert parse_args(["prod.yaml", verb]).command == verb


@pytest.mark.parametrize(("noun", "says", "options"), [
    (["config"], "alone, or with these, it shows and checks the configuration:", ["KEY", "--changed", "--file FILE",
                                                                           "--verbose", "--json"]),
    (["admin", "dlq"], "alone, or with these, it lists them:", ["--status", "--table", "--limit", "--verbose",
                                                                            "--raw", "--json"]),
    (["admin", "transactions"], "alone, or with these, it lists them:", ["--status", "--limit", "--json"]),
])
def test_a_bare_nouns_help_says_how_it_lists(noun: list[str], says: str, options: list[str], wrapper: None,
                                            capsys: pytest.CaptureFixture[str]) -> None:
    """S18, S21: the listing is a hidden action, so the noun's own help names its options (and
    still its write actions, and never a hidden option), before the common options, which stay
    last (other27)."""
    with pytest.raises(SystemExit):
        main([CONFIG, *noun, "--help"])
    out = capsys.readouterr().out
    listing = out.split(says + "\n", 1)[1].split("\n\ncommon options:\n", 1)[0]
    assert [line.split()[0].rstrip(",") for line in listing.splitlines()
            if line.startswith("  -") or line.startswith("  K")] == [option.split()[0] for option in options]
    assert "actions:" in out.split(says)[0] and out.index(says) < out.index("\ncommon options:\n")
    assert out.split("\ncommon options:\n", 1)[1].splitlines()[0].split() == ["-h,", "--help", "Show", "this",
                                                                               "help."]
    assert max(len(line) for line in out.splitlines()) <= 76


def test_rollback_help_says_what_each_form_does_in_and_out_of_a_terminal(wrapper: None,
                                                                         capsys: pytest.CaptureFixture[str]) -> None:
    """qw16 of the 2026-12-09 CLI benchmark: the help ends with what rollback alone, --apply in a
    terminal and --apply without one do (rank 9: --apply asks the word in a terminal, --yes asks
    nothing), within 76 columns, after the common options, with --json listed and the exit codes
    last (other4, other9, other27). Decision 3 of 2026-12-18 (G10-05, G10-06): the reason, then
    one confirm word, rollback or force; no verify question and no wait question (--verify
    compares without asking, --wait is a flag)."""
    with pytest.raises(SystemExit):
        main([CONFIG, "rollback", "--help"])
    out = capsys.readouterr().out
    epilog = " ".join(out.split("\ncommon options:\n", 1)[1].split("\n\n", 1)[1].split())
    assert epilog.startswith("Alone, in a terminal: the checks and what would change, then the reason and one "
                             "word: rollback when the checks are clean, force when a check fails (the preview "
                             "lists what force accepts).")
    for form in ("Without a terminal: the dry run (exit 0 when it would roll back, 1 when a check fails)",
                 "--apply in a terminal: the same screen, then only the word (--reason gives the reason, --force "
                 "lets the word be force, --yes asks nothing)", "--apply without a terminal rolls back at once: for "
                 "scripts.", "--verify compares every table with the checks, without asking",
                 "--wait, alone in a terminal: when every check that fails passes by waiting"):
        assert form in epilog, form
    said = " ".join(out.split())
    assert "Type verify" not in said and "verify stale tables now" not in said and "it asks first" not in said
    assert "In a terminal it shows the checks and asks one word: rollback, or force when a check fails and " \
           "--force is given; --yes asks nothing." in said
    assert "It asks nothing, with or without a terminal." in said
    assert "With --apply: ask nothing (for scripts)." in said and "with --yes" not in said
    assert max(len(line) for line in out.splitlines()) <= 76 and "--json" in out
    assert epilog.endswith(" ".join(EXITS["rollback"].split()))


def _verbose_leaves() -> Iterator[tuple[str, ...]]:
    """Every command path whose parser takes --verbose."""
    def walk(parser: argparse.ArgumentParser, path: tuple[str, ...]) -> Iterator[tuple[str, ...]]:
        for action in parser._actions:
            if isinstance(action, argparse._SubParsersAction):
                for name, child in action.choices.items():
                    yield from walk(child, (*path, name))
                return
        if any("--verbose" in action.option_strings for action in parser._actions):
            yield path

    yield from walk(build_parser(), ())


def test_v_is_verbose_wherever_verbose_is() -> None:
    """qw18 of the 2026-12-09 CLI benchmark: -v, which status had, on every command with
    --verbose, with the same result; dfr alone takes it too."""
    leaves = list(_verbose_leaves())
    assert ("status",) in leaves and ("rollback",) in leaves and ("admin", "dlq", "list") in leaves
    needs = {("verify",): ["--tables", "app.t"], ("admin", "resync"): ["--all"],
             ("admin", "checkpoint", "reset"): ["--all"], ("admin", "mapping", "refresh"): []}
    for path in leaves:
        if not path:
            continue
        words = [CONFIG, *path, *needs.get(path, [])]
        try:
            long = parse_args([*words, "--verbose"])
        except SystemExit:
            continue                      # a form that needs more than this to parse
        short = parse_args([*words, "-v"])
        assert short.verbose is True and long.verbose is True, path
        assert vars(short) == vars(long), path
    assert parse_args([CONFIG, "-v"]).verbose is True
    assert parse_args([CONFIG]).verbose is False


def _value_options(parser: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], Any]]:
    """Every option of every command that takes a value, with its command's words."""
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from _value_options(child, (*path, name))
        elif action.option_strings and action.nargs != 0 and action.help != argparse.SUPPRESS:
            yield path, action


def test_every_value_option_names_its_value() -> None:
    """other28 of the 2026-12-09 CLI benchmark: --max-records MAX_RECORDS, --max-dsql-qps
    MAX_DSQL_QPS and --limit LIMIT, argparse's dest in capitals. Every option that takes a value
    names it (N, QPS, TIME, ID ...) or lists its choices."""
    named = {(path, action.option_strings[-1]): action.metavar for path, action in _value_options(build_parser())}
    assert all(action.metavar is not None or action.choices for _, action in _value_options(build_parser())), [
        (path, action.option_strings) for path, action in _value_options(build_parser())
        if action.metavar is None and not action.choices]
    assert named[(("run",), "--max-records")] == "N" and named[(("verify",), "--max-dsql-qps")] == "QPS"
    assert named[(("admin", "dlq", "list"), "--limit")] == "N"
    assert named[(("admin", "transactions", "show"), "--limit")] == "N"


def test_logs_times_are_utc_in_its_help(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """qw18 of the 2026-12-09 CLI benchmark: the wrapper runs journalctl with TZ=UTC, so --since
    and --until read UTC, as every time dfr prints; the help says so."""
    with pytest.raises(SystemExit):
        main([CONFIG, "logs", "--help"])
    out = " ".join(capsys.readouterr().out.split())
    # Its examples in the forms journalctl reads (other12 of the benchmark review; STYLE rule 38):
    # dfr's own, a relative time, an ago and the two days, which a read filter may take.
    assert "From TIME in UTC: '2026-12-03 04:59 UTC', -1h, '30m ago', today or yesterday." in out
    assert "Up to TIME, in the forms --since takes." in out


@pytest.mark.parametrize(("words", "option", "says"), [
    (["admin", "checkpoint", "reset"], "--to", "oldest: the oldest record Kinesis still holds; or TIME, when records "
     "arrived, within the retention: '2026-12-03 04:59 UTC', or ISO 8601 with Z or an offset."),
    (["admin", "checkpoint", "replay"], "--since", "Table replay: read every shard from TIME: '2026-12-03 04:59 "
     "UTC', or ISO 8601 with Z or an offset."),
    (["logs"], "--since", "From TIME in UTC: '2026-12-03 04:59 UTC', -1h, '30m ago', today or yesterday."),
])
def test_the_time_options_give_the_one_example(wrapper: None, capsys: pytest.CaptureFixture[str], words: list[str],
                                               option: str, says: str) -> None:
    """The benchmark review of 2026-12-09, other10 to other12: the helps said "ISO 8601" alone, and
    the refusals "add Z or +09:00" with fixed November dates. One example now, dfr's own form, the
    one its screens print (timeinput.EXAMPLE)."""
    out = " ".join(_help([CONFIG, *words, "--help"], capsys).split())
    assert says in out and option in out
    assert "+09:00" not in out and "2026-11-" not in out


def test_configure_example_gives_the_one_example_too() -> None:
    """The review of batch D, D-C6: dfr configure --example's baseline.cutover_at said "e.g.
    2026-11-01T09:00:00Z"; it is the shared example's ISO form (the clone's script writes ISO)."""
    from dsql_fallback_replicator import timeinput
    from dsql_fallback_replicator.config.example import render_example_config

    text = render_example_config()
    assert f"Cut over time with a timezone, e.g. {timeinput.ISO_EXAMPLE}." in " ".join(
        line.lstrip("# ") for line in text.splitlines()).replace("  ", " ")
    assert "+09:00" not in text and "2026-11-" not in text


# --------------------------------------------------------------------------- batch D (G2)

def _leaf_parsers() -> Iterator[tuple[tuple[str, ...], argparse.ArgumentParser]]:
    """Every parser with its words (the root's is ``()``)."""
    def walk(parser: argparse.ArgumentParser, path: tuple[str, ...]) -> Iterator[tuple[tuple[str, ...],
                                                                                    argparse.ArgumentParser]]:
        yield path, parser
        for action in parser._actions:
            if isinstance(action, argparse._SubParsersAction):
                for name, child in action.choices.items():
                    yield from walk(child, (*path, name))

    yield from walk(build_parser(), ())


@pytest.mark.parametrize("wrapped", ["1", "0"])
def test_json_is_listed_in_every_help_that_takes_it(wrapped: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """other4 of the 2026-12-09 CLI benchmark: --json worked everywhere and was listed nowhere; each
    help that takes it lists it, with the runbook section that says what the document holds (the
    root's is dfr alone's, dfr --help's own text)."""
    monkeypatch.setenv("DFR_WRAPPER", wrapped)
    seen = []
    for path, parser in _leaf_parsers():
        listing = getattr(parser, "bare", None)       # a bare noun's help lists its hidden listing's too
        takes = [action for action in (*parser._actions, *(listing._actions if listing else ()))
                 if "--json" in action.option_strings]
        text = " ".join(parser.format_help().split())
        if not takes:
            assert "--json " not in text, path
            continue
        seen.append(path)
        assert "--json" in text and "(runbook, JSON documents)" in text, path
        if path:
            assert takes[0].help == JSON_HELP and " ".join(JSON_HELP.split()) in text, path
    assert {(), ("status",), ("check",), ("init",), ("verify",), ("rollback",), ("run",), ("admin", "dlq", "list"),
            ("admin", "checkpoint", "reset")} <= set(seen)
    assert not {("start",), ("stop",), ("teardown",)} & set(seen)


_COMMON_LINES = {"-h, --help": "Show this help.", "--debug": "Stack traces, and each AWS and database call.",
                 "--no-color": "No color; NO_COLOR=1 does the same.",
                 "--set KEY=VALUE": "Use VALUE for KEY in this command only."}


@pytest.mark.parametrize("wrapped", ["1", "0"])
def test_every_help_ends_with_the_common_options_one_line_each(wrapped: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """other27 of the 2026-12-09 CLI benchmark (STYLE rule 43): -h, --debug, --no-color and --set
    came first in every help; now the command's own options come first and ``common options:`` is
    the last group, one line each, -h worded "Show this help."; only the epilog (exit codes,
    examples, rollback's forms) follows it. A command that refuses --set lists three."""
    monkeypatch.setenv("DFR_WRAPPER", wrapped)
    checked = 0
    for path, parser in _leaf_parsers():
        if path == ("admin",):
            continue                # dfr admin --help is written out: its sentence names them (S26)
        text = parser.format_help()
        assert "\ncommon options:\n" in text, path
        head, tail = text.split("\ncommon options:\n", 1)
        group = tail.split("\n\n", 1)[0].splitlines()
        rows = {line[2:].split("  ", 1)[0]: " ".join(line[2:].split("  ", 1)[1].split()) if "  " in line[2:] else ""
                for line in group}
        assert group[0].split()[:4] == ["-h,", "--help", "Show", "this"], (path, group)
        assert all(line.startswith("  -") for line in group), (path, group)     # one line each
        sets = any("--set" in action.option_strings for action in parser._actions)
        try:
            leaf_sets = surface.find(path).takes_set
        except KeyError:            # a group (admin state): it lists --set when one of its commands takes it
            leaf_sets = False
        assert sets == (not path or surface.set_taken(path) or leaf_sets), path
        expected = dict(_COMMON_LINES) if sets else {
            key: value for key, value in _COMMON_LINES.items() if key != "--set KEY=VALUE"}
        assert rows == expected, (path, rows)
        assert "show this help message and exit" not in text
        epilog = tail.split("\n\n", 1)[1] if "\n\n" in tail else ""
        assert "options:" not in epilog and "  -h, --help" not in head, path
        checked += 1
    assert checked > 30


def _runbook_exit_codes() -> str:
    from pathlib import Path

    text = (Path(__file__).resolve().parents[2] / "docs" / "runbook.md").read_text(encoding="utf-8")
    return " ".join(text.split("\n## Exit codes\n", 1)[1].split("\n## ", 1)[0].split())


# The numbers of each command's exit line: each has a row in the runbook's Exit codes table.
# verify has no 2 of its own since it asks nothing (G08): a usage error's 2 is every command's.
_EXIT_NUMBERS = {"status": {0, 1, 2, 3, 4}, "check": {0, 1, 2, 3, 4}, "verify": {0, 1, 3},
                 "rollback": {0, 1, 2, 3}, "start": {0, 1, 2, 3, 4}}


@pytest.mark.parametrize("command", sorted(EXITS))
def test_the_exit_lines_are_the_runbooks(command: str, wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """other9 of the 2026-12-09 CLI benchmark: status, check, verify, rollback and start end with
    their exit codes; the runbook's Exit codes section sends the reader to them and has a row for
    each number (re-test batch 11: it no longer says each command's codes again); no 4 for
    rollback, which the runbook gives run alone."""
    out = _help([CONFIG, command, "--help"], capsys)
    assert max(len(line) for line in out.splitlines()) <= 76
    last = " ".join(out.rstrip("\n").split("\n\n")[-1].split())
    assert last == " ".join(EXITS[command].split()), last
    numbers = {int(number) for number in re.findall(r"(?:Exit:|,|or) (\d) ", last)}
    assert numbers == _EXIT_NUMBERS[command], numbers
    runbook = _runbook_exit_codes()
    sentence = "The `--help` of `status`, `check`, `verify`, `rollback` and `start` ends with its exit codes"
    assert sentence in runbook and f"`{command}`" in sentence
    assert all(f"| {n} |" in runbook for n in _EXIT_NUMBERS[command])
    # status's usage error is its 3, never a verdict code (main._Parser.status_usage): the code-3 row
    # says so, since row 2's "configuration or usage error" is every other command's (the review of
    # re-test batch 11).
    assert command != "status" or "`status` unavailable or a usage error" in runbook
    # A code stays on the line of its word (4 FROZEN).
    assert not any(re.search(r"\s\d$", line) for line in out.rstrip("\n").split("\n\n")[-1].splitlines()), out


@pytest.mark.parametrize("path", sorted(EXAMPLES), ids=" ".join)
def test_the_examples_run_as_shown(path: tuple[str, ...], wrapper: None, capsys: pytest.CaptureFixture[str],
                                   monkeypatch: pytest.MonkeyPatch) -> None:
    """other9: an example where a value's form is not plain (a time for checkpoint reset and
    replay, verify's key in key order), at the end of the help; the parser and the handler's
    option checks take it as printed."""
    import shlex

    from .documented_commands import problem, stub_handlers

    out = _help([CONFIG, *path, "--help"], capsys)
    lead, words = EXAMPLES[path]
    body = out.split(lead + "\n", 1)[1].split("\n\n", 1)[0]
    printed = " ".join(line.strip().rstrip("\\").strip() for line in body.splitlines())
    assert shlex.split(printed) == ["dfr", *words]
    assert max(len(line) for line in out.splitlines()) <= 76
    stub_handlers(monkeypatch)
    assert problem(printed) is None


@pytest.mark.parametrize(("argv", "code", "offered"), [
    ([CONFIG, "status", "--config", "rehearsal", "--verbose"], 3, "dfr --config rehearsal status --verbose"),
    ([CONFIG, "check", "--config=rehearsal"], 2, "dfr --config rehearsal check"),
])
def test_config_after_the_command_says_it_goes_first(wrapper: None, capsys: pytest.CaptureFixture[str],
                                                     argv: list[str], code: int, offered: str) -> None:
    """The review of batch D, D-UX-5: dfr status --config rehearsal said only "unrecognized
    arguments" and its options; it says where --config goes, with the command it was. status's
    usage errors stay 3 (never a verdict)."""
    with pytest.raises(SystemExit) as caught:
        main(argv)
    assert caught.value.code == code
    err = capsys.readouterr().err
    assert err.startswith("error: --config NAME goes first, before any other word\n"), err
    assert err.rstrip("\n").endswith(f"next: [host] put it first:\n    {offered}"), err
    assert rendered_problems(err) == [], err


def test_off_the_wrapper_a_misplaced_config_names_the_file_first(monkeypatch: pytest.MonkeyPatch,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("DFR_WRAPPER", raising=False)
    with pytest.raises(SystemExit):
        main(["check", "--config", "rehearsal"])
    err = capsys.readouterr().err
    # Line 1 fits 76 cells with its lead (it wrapped at 86); the why is --verbose's.
    assert err.startswith("error: --config NAME is the wrapper's word; the program takes the file first\n\n"
                          "next: [host] name the file first:\n"), err
    assert "why:" not in err
    assert "dsql-fallback-replicator /etc/dsql-fallback-replicator/rehearsal.yaml \\\n      check\n" in err, err
    assert max(len(line) for line in err.splitlines()) <= 76
    assert "--config NAME" not in _help(["--help"], capsys)


def test_the_admin_help_s_exit_codes_are_the_runbooks(wrapper: None, capsys: pytest.CaptureFixture[str]) -> None:
    """The review of batch D, D-C7: dfr admin --help's exit codes said 3 cannot tell only; each
    meaning of 2 and 3 the runbook's Exit codes table gives (a bug in dfr where 1 is an answer;
    sudo's refusal) is in it, within 76 columns, and each number is one of the table's."""
    out = _help([CONFIG, "admin", "--help"], capsys)
    block = out.split("\nexit codes:\n", 1)[1]
    assert max(len(line) for line in block.splitlines()) <= 76
    flat = " ".join(block.split())
    runbook = _runbook_exit_codes()
    for said, row in (("a bug in dfr where 1 is an answer (verify, the dry run, status, dfr alone)",
                       "a bug in dfr where 1 is an answer, in `verify`, `rollback --dry-run`"),
                      ("or sudo would not run it (3 for status, check and dfr alone)",
                       "sudo would not run it for this account (`sudo_refused`"),
                      ("3 cannot tell", "The others: cannot tell (`check: cannot tell: …`)")):
        assert said in flat and row in runbook, said
    numbers = {int(number) for number in re.findall(r"^  (\d)  ", block, re.MULTILINE)}
    assert numbers == {0, 1, 2, 3, 4} and all(f"| {n} |" in runbook for n in numbers)
