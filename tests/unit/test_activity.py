# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The activity log: one line per command, with when, who and how it ended (E1, D110)."""

from __future__ import annotations

import copy
import io
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
import yaml

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli.main import main

from .conftest import _MINIMAL

LINE = r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ  "


@pytest.fixture(autouse=True)
def _defaults() -> Any:
    yield
    activity.configure(activity.DEFAULT_PATH, None)
    activity._notes.clear()


def config_file(tmp_path: Path, **observability: Any) -> tuple[Path, Path]:
    log = tmp_path / "log" / "activity.log"
    log.parent.mkdir()
    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": str(log), **observability}
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))
    return path, log


def test_each_command_leaves_one_line_with_who_what_and_how_it_ended(tmp_path: Path, monkeypatch: Any,
                                                                     capsys: Any) -> None:
    """The user asked for a record of what was done, with the time: it was only in shell
    histories, and the journal has run's own log, not the commands run next to it."""
    monkeypatch.setenv("SUDO_USER", "ssm-user")          # what the dfr wrapper's sudo -u dfr keeps
    config, log = config_file(tmp_path)
    assert main([str(config), "setup", "sql"]) == 0
    capsys.readouterr()
    [entry] = log.read_text().splitlines()
    assert __import__("re").match(LINE + r"ssm-user  setup sql  → exit 0 · \d+\.\ds$", entry), entry
    assert str(config) not in entry                       # the file is the same for every command


def test_a_failed_command_says_why(tmp_path: Path, monkeypatch: Any, capsys: Any) -> None:
    monkeypatch.setenv("SUDO_USER", "ssm-user")
    monkeypatch.setenv("DFR_TARGET_PASSWORD", "not-used-here")
    config, log = config_file(tmp_path)
    data = yaml.safe_load(config.read_text())
    # Read, then refused: a target nothing listens on (the error is the command's own).
    data["target"].update(host="127.0.0.1", port=1, tls="disable",
                          credentials={"username": "dfr_run", "password_env": "DFR_TARGET_PASSWORD"})
    config.write_text(yaml.safe_dump(data))
    code = main([str(config), "admin", "dlq"])
    err = capsys.readouterr().err
    entry, *kept = log.read_text().splitlines()
    assert code != 0 and f"admin dlq  → exit {code} · " in entry, (entry, err)
    assert entry.endswith(" · error: " + err.splitlines()[0].removeprefix("error: ")), (entry, err)
    # Line 1 is the error's own (``error: <what>``): said once, as the error part (said: only for
    # another line 1). The record keeps the full rendering of a read-only command too (the
    # 2026-12-18 redesign, decision 1), its why included.
    assert " · said: " not in entry, entry
    assert kept and all(row.startswith(activity.OUTPUT_PREFIX) for row in kept)
    assert kept[0] == activity.OUTPUT_PREFIX + err.splitlines()[0]


def test_the_verbose_log_keeps_the_screen_output_without_colors(tmp_path: Path, capsys: Any,
                                                                   monkeypatch: Any) -> None:
    """The screen of a command that changes something (S36): run --reset-crash-limit here. A
    read-only command's screen is never kept (setup sql), only its line."""
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    config, log = config_file(tmp_path, activity_log_verbose=True)
    assert main([str(config), "run", "--reset-crash-limit"]) == 0
    printed = capsys.readouterr().out
    lines = log.read_text().splitlines()
    assert " run --reset-crash-limit  → exit 0" in lines[0]
    kept = [row[len(activity.OUTPUT_PREFIX):] for row in lines[1:]]
    # The screen as printed, then what only the record holds (the 2026-12-18 redesign, decision 1):
    # the sentinel's path, which line 1 no longer names.
    assert printed.splitlines() == ["nothing to do: no restart stop is set"], printed
    assert kept[:-1] == printed.splitlines() and kept[-1].startswith("no sentinel: ") \
        and kept[-1].endswith(".sentinel"), kept
    assert all(row.startswith(activity.OUTPUT_PREFIX) for row in lines[1:])
    assert main([str(config), "setup", "sql"]) == 0
    assert capsys.readouterr().out
    lines = log.read_text().splitlines()
    assert " setup sql  → exit 0" in lines[-1] and not lines[-1].startswith(activity.OUTPUT_PREFIX)


# --------------------------------------------------------------------------- the day's record (rank 10 (3))


@pytest.mark.parametrize(("path", "default", "every", "none"), [
    (("rollback",), True, True, False), (("teardown",), True, True, False), (("start",), True, True, False),
    (("stop",), True, True, False), (("init",), True, True, False), (("admin", "resync"), True, True, False),
    (("admin", "dlq", "purge"), True, True, False), (("admin", "dlq", "replay"), True, True, False),
    (("admin", "checkpoint", "reset"), True, True, False), (("admin", "checkpoint", "replay"), True, True, False),
    (("admin", "mapping", "refresh"), True, True, False), (("admin", "state", "unfreeze"), True, True, False),
    (("admin", "state", "reset"), True, True, False), (("admin", "state", "drop"), True, True, False),
    (("admin", "transactions", "ack"), True, True, False),
    (("configure",), True, True, False), (("config", "set"), True, True, False), (("verify",), True, True, False),
    ((), True, True, False), (("check",), True, True, False), (("config",), True, True, False),
    (("admin", "dlq"), True, True, False), (("setup",), True, True, False),
    (("config", "set-password"), False, False, False), (("shell",), False, False, False),
    (("run",), False, False, False), (("status",), False, False, False), (("logs",), False, False, False),
])
def test_which_screens_the_log_keeps(path: tuple[str, ...], default: bool, every: bool, none: bool) -> None:
    """The 2026-12-18 redesign (the user's decision 1): activity_log_verbose null (the default)
    and true keep every command's full rendering, false none; never a view's (status, logs,
    shell), set-password's or run's own (batch B's D20)."""
    for verbose, kept in ((None, default), (True, every), (False, none)):
        assert activity.keeps_output(path, settings=activity.Settings(verbose=verbose)) is kept, (path, verbose)
    assert activity.Settings().verbose is None and activity.current.verbose is None
    # run --reset-crash-limit is a person's command, kept; run itself never.
    assert activity.keeps_output(("run",), settings=activity.Settings(verbose=True), reset_crash_limit=True)
    assert activity.keeps_output(("run",), settings=activity.Settings(verbose=None), reset_crash_limit=True)
    assert not activity.keeps_output(("run",), settings=activity.Settings(verbose=False), reset_crash_limit=True)
    # So is run --check (its checks' screen); run --dry-run prints records' values: never.
    assert activity.keeps_output(("run",), settings=activity.Settings(verbose=None), check=True)
    assert not activity.keeps_output(("run",), settings=activity.Settings(verbose=None))
    assert set(activity.RECORDED).isdisjoint(activity.NEVER_KEPT)
    assert set(activity.VIEWS) >= {("status",), ("logs",), ("shell",)}


def test_by_default_a_rollback_keeps_its_screen_and_config_set_too(tmp_path: Path, capsys: Any,
                                                                     monkeypatch: Any) -> None:
    """The default (activity_log_verbose absent) through main: a command's screen is under its
    line, masked and without colors, the 256 KiB cap holds; a config set's too (every command
    keeps its rendering since the 2026-12-18 redesign)."""
    from dsql_fallback_replicator.cli import commands

    config, log = config_file(tmp_path)

    def rollback(args: Any) -> int:
        commands.load_config_from_args(args)          # as the real one: the configuration's settings
        print("\x1b[1mrollback would refuse\x1b[0m: password=hunter2 in the reason")
        for _ in range(activity.MAX_OUTPUT // 50):    # short words: masking a long run of letters is slow
            print("row 1 of the trust table, 12 changes since the match .")
        return 1

    def config_set(args: Any) -> int:
        commands.load_config_from_args(args)
        print("set target.port=5433 in config.d/90-local.yaml")
        return 0

    monkeypatch.setattr(commands, "cmd_rollback", rollback)
    monkeypatch.setattr(commands, "cmd_config", config_set)
    assert main([str(config), "rollback", "--dry-run"]) == 1
    assert main([str(config), "config", "set", "target.port=5433"]) == 0
    capsys.readouterr()
    lines = log.read_text().splitlines()
    assert " rollback --dry-run  → exit 1" in lines[0]
    at = next(n for n, row in enumerate(lines) if " config set target.port=5433  → exit 0" in row)
    kept = [row for row in lines[1:at] if row.startswith(activity.OUTPUT_PREFIX)]
    assert kept[0] == f"{activity.OUTPUT_PREFIX}rollback would refuse: password=*** in the reason"
    assert "hunter2" not in log.read_text() and "\x1b" not in log.read_text()
    assert kept[-1].startswith(f"{activity.OUTPUT_PREFIX}… ") and kept[-1].endswith(" more characters not kept")
    assert lines[at + 1:] == [f"{activity.OUTPUT_PREFIX}set target.port=5433 in config.d/90-local.yaml"]
    # false keeps none: the line alone.
    (tmp_path / "off").mkdir()
    config, log = config_file(tmp_path / "off", activity_log_verbose=False)
    assert main([str(config), "rollback", "--dry-run"]) == 1
    capsys.readouterr()
    assert len(log.read_text().splitlines()) == 1


def test_the_word_typed_at_a_question_is_kept_and_nothing_else_typed() -> None:
    """The terminal echoes what is typed itself: the kept screen had the question with no answer
    after it. The command's word goes in after it; anything else typed (a password by mistake, a
    stray word) never: the line just ends."""
    from dsql_fallback_replicator.cli import prompt

    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    for typed, kept in (("purge\n", "Type purge to delete them: purge\n"),
                        ("hunter2\n", "Type purge to delete them: \n"),
                        ("", "Type purge to delete them: \n")):
        parts: list[str] = []
        screen = activity.Tee(Terminal(), parts)
        prompt.ask_word("Type purge to delete them", ["purge"], stdin=Terminal(typed), out=screen)  # type: ignore[arg-type]
        assert "".join(parts) == kept
        assert screen.target.getvalue() == ("Type purge to delete them: " + ("\n" if not typed else ""))
    # A stream that is no Tee (no log copy) gets nothing.
    plain = io.StringIO()
    activity.typed(plain, "purge")
    assert plain.getvalue() == ""


def test_a_free_answer_ends_its_kept_line_and_the_next_question_starts_its_own() -> None:
    """The rollback's reason (``ask_line``) then its word (``ask_word``): the kept output ended the
    reason's line nowhere, so the word's question stood on it (``Why do you roll back? (recorded
    with the rollback): Type rollback to …``). The reason itself is never kept (the rollback
    records it); its line ends, and an empty answer asked again ends its own line too."""
    from dsql_fallback_replicator.cli import prompt

    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    parts: list[str] = []
    screen = activity.Tee(Terminal(), parts)
    stdin = Terminal("\nthe primary is down password=hunter2\nrollback\n")
    reason = prompt.ask_line("Why do you roll back? (recorded with the rollback)", stdin=stdin,
                             out=screen)  # type: ignore[arg-type]
    word = prompt.ask_word("Type rollback to freeze replication", ["rollback"], stdin=stdin,
                           out=screen)  # type: ignore[arg-type]
    assert (reason, word) == ("the primary is down password=hunter2", "rollback")
    assert "".join(parts).splitlines() == ["Why do you roll back? (recorded with the rollback): ",
                                           "Why do you roll back? (recorded with the rollback): ",
                                           "Type rollback to freeze replication: rollback"]
    assert "hunter2" not in "".join(parts)


def test_secrets_in_a_command_line_are_masked() -> None:
    text = activity.line(["rollback", "--apply", "--reason", "password=hunter2 incident"], result="exit 0 · 1.0s",
                         now=datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc), user="ssm-user")
    assert text.startswith("2026-11-30T09:00:00Z  ssm-user  rollback --apply --reason ")
    assert "hunter2" not in text


@pytest.mark.parametrize(("sql", "kept"), [
    ("ALTER ROLE dfr_run PASSWORD 'Hunter2Hunter2'", "ALTER ROLE dfr_run PASSWORD '***'"),
    ("CREATE ROLE dfr_run WITH LOGIN ENCRYPTED PASSWORD 'it''s-secret' VALID UNTIL 'infinity'",
     "CREATE ROLE dfr_run WITH LOGIN ENCRYPTED PASSWORD '***' VALID UNTIL 'infinity'"),
    ("CREATE USER 'dfr_run'@'%' IDENTIFIED BY 'Hunter2Hunter2'", "CREATE USER 'dfr_run'@'%' IDENTIFIED BY '***'"),
    ('ALTER USER dfr_run IDENTIFIED BY "Hunter2\\"Hunter2"; SELECT 1',
     'ALTER USER dfr_run IDENTIFIED BY "***"; SELECT 1'),
    ("ALTER USER u IDENTIFIED WITH caching_sha2_password BY 'Hunter2Hunter2'",
     "ALTER USER u IDENTIFIED WITH caching_sha2_password BY '***'"),
    ("SET PASSWORD FOR 'u'@'%' = 'Hunter2Hunter2'", "SET PASSWORD FOR 'u'@'%' = '***'"),
    ("alter user u identified via ed25519 using password('Hunter2Hunter2')",
     "alter user u identified via ed25519 using password('***')"),
    ("SELECT 'a', \"b\" FROM t WHERE x = 'Hunter2'", "SELECT 'a', \"b\" FROM t WHERE x = 'Hunter2'"),
    ("ALTER ROLE r PASSWORD $$Hunter2Hunter2$$", "ALTER ROLE r PASSWORD $$***$$"),
    ("ALTER ROLE r PASSWORD $pw$Hunter2Hunter2$pw$ LOGIN", "ALTER ROLE r PASSWORD $pw$***$pw$ LOGIN"),
    ("ALTER ROLE r PASSWORD E'Hunter2Hunter2\\'x'", "ALTER ROLE r PASSWORD '***'"),
])
def test_sql_password_literals_given_to_the_shell_are_masked(sql: str, kept: str) -> None:
    """dfr shell target -c "... IDENTIFIED BY '...'" kept the password in the log: redact masks
    only key=value and key: value forms, and shlex.join quotes the literal apart."""
    text = activity.command_text(["shell", "target", "-c", sql])
    assert "Hunter2Hunter2" not in text and "it''s-secret" not in text
    assert __import__("shlex").split(text) == ["shell", "target", "-c", kept]


def test_the_shells_sql_reaches_the_log_masked(tmp_path: Path, monkeypatch: Any) -> None:
    from dsql_fallback_replicator.cli import shell_cmd

    monkeypatch.setattr(shell_cmd, "run_shell", lambda cfg, which, rest, write=False, gate=None: 0)
    config, log = config_file(tmp_path)
    sql = "ALTER USER 'dfr_run'@'%' IDENTIFIED BY 'Hunter2Hunter2'"
    assert main([str(config), "shell", "--write", "target", "-e", sql]) == 0
    [entry] = log.read_text().splitlines()
    assert "shell --write target -e " in entry and "IDENTIFIED BY" in entry
    assert "Hunter2Hunter2" not in entry


def test_who_ran_it() -> None:
    assert activity.who({"SUDO_USER": "ssm-user", "INVOCATION_ID": "x"}) == "ssm-user"
    assert activity.who({"INVOCATION_ID": "abc"}) == "systemd"


def test_no_log_directory_writes_nothing_and_an_unwritable_one_says_so(tmp_path: Path) -> None:
    stderr = io.StringIO()
    missing = activity.Settings(str(tmp_path / "nowhere" / "activity.log"))
    assert activity.write("x\n", settings=missing, stderr=stderr) is False and stderr.getvalue() == ""
    locked = tmp_path / "locked"
    locked.mkdir()
    (locked / "activity.log").mkdir()          # a directory where the file goes: cannot be opened
    assert activity.write("x\n", settings=activity.Settings(str(locked / "activity.log")), stderr=stderr) is False
    assert stderr.getvalue().startswith("note: activity log not written")
    assert activity.write("x\n", settings=activity.Settings(None), stderr=stderr) is False     # turned off


def test_the_log_moves_to_dot_one_past_its_size(tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.setattr(activity, "MAX_BYTES", 10)
    settings = activity.Settings(str(tmp_path / "activity.log"))
    activity.write("first line, long enough\n", settings=settings)
    activity.write("second\n", settings=settings)
    assert (tmp_path / "activity.log.1").read_text() == "first line, long enough\n"
    assert (tmp_path / "activity.log").read_text() == "second\n"
    assert activity.read(settings) == ["first line, long enough", "second"]


def test_dfr_activity_shows_the_latest(tmp_path: Path, capsys: Any) -> None:
    config, log = config_file(tmp_path)
    log.write_text("".join(f"2026-11-30T09:0{i}:00Z  ssm-user  status  → exit 0 · 0.5s\n" for i in range(5))
                   + "2026-11-30T09:09:00Z  ssm-user  setup sql  → exit 0 · 0.1s\n"
                   + f"{activity.OUTPUT_PREFIX}-- dsql-fallback-replicator\n")
    assert main([str(config), "activity", "--last", "2"]) == 0
    out = capsys.readouterr().out.splitlines()
    # G09 of the 2026-12-18 redesign: line 1 says what is shown, without a total or the path;
    # one date line a UTC day; each row the time, who, the command and how it ended. The file
    # keeps its own form. A view points nowhere: no More: line.
    assert out == ["the last 2 commands run on this host", "",
                   "2026-11-30 UTC",
                   "  09:04:00  ssm-user  status     exit 0",
                   "  09:09:00  ssm-user  setup sql  exit 0"]
    assert log.read_text().startswith("2026-11-30T09:00:00Z  ")
    # --output: the last command in full, its kept screen without the file's "    | ".
    assert main([str(config), "activity", "--last", "1", "--output"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "the last command run on this host, in full", "",
        "2026-11-30 UTC",
        "  09:09:00  ssm-user  setup sql  exit 0 (0.1s)", "",
        "-- dsql-fallback-replicator"]
    assert main([str(config), "activity"]) == 0
    assert capsys.readouterr().out.splitlines()[0] == "the 6 commands run on this host"
    assert len(log.read_text().splitlines()) == 7          # looking is not recorded


def test_run_writes_a_line_when_it_starts(tmp_path: Path) -> None:
    settings = activity.Settings(str(tmp_path / "activity.log"))
    activity.configure(settings.path, False)
    activity.words = ["run"]
    activity.started()
    assert activity.read(settings)[0].endswith("  run  → started")



@pytest.mark.parametrize("words", [["rollback"], ["rollback", "--wait", "5m"], ["admin", "resync", "--all"],
                                   ["teardown", "--yes"]])
def test_a_rollback_a_resync_and_a_teardown_write_a_line_when_they_start(tmp_path: Path, words: list[str]) -> None:
    """Rank 2 (3) of the 2026-12-09 CLI benchmark: their questions can wait for a person, and a
    killed one writes no end line; the started line reads back as any command's line."""
    settings = activity.Settings(str(tmp_path / "activity.log"))
    activity.configure(settings.path, False)
    activity.words = words
    activity.started()
    [line] = activity.read(settings)
    entry = activity.parse_line(line)
    assert entry is not None and entry.command == " ".join(words) and entry.result == "started"
    assert entry.exit_code is None


def test_the_service_may_write_the_default_log() -> None:
    """ProtectSystem=strict leaves /var read-only to run except the unit's own directories."""
    import configparser

    unit = configparser.ConfigParser(strict=False, interpolation=None)
    unit.optionxform = str  # type: ignore[assignment,method-assign]
    unit.read(Path(__file__).resolve().parents[2] / "deploy" / "dsql-fallback-replicator.service", encoding="utf-8")
    assert unit["Service"]["ProtectSystem"] == "strict"
    assert Path(activity.DEFAULT_PATH).parent == Path("/var/log") / unit["Service"]["LogsDirectory"]


# ----------------------------------------------------------------------------- the words as typed


@pytest.mark.parametrize(("words", "text"), [
    (["shell", "target", "--write", "-c", "UPDATE app.orders SET status = 'paid' WHERE id = 9000001"],
     """shell target --write -c "UPDATE app.orders SET status = 'paid' WHERE id = 9000001\""""),
    (["rollback", "--apply", "--reason", "DSQL incident"], 'rollback --apply --reason "DSQL incident"'),
    (["shell", "target", "-c", "SELECT $1"], "shell target -c 'SELECT $1'"),
    (["shell", "target", "-c", 'SELECT "Col" FROM t'], """shell target -c 'SELECT "Col" FROM t'"""),
    (["shell", "target", "-c", "SELECT 'it''s'"], '''shell target -c "SELECT 'it''s'"'''),
    (["shell", "target", "-c", "SELECT `x`"], "shell target -c 'SELECT `x`'"),
    (["shell", "target", "-c", "SELECT 'hi!'"], """shell target -c 'SELECT '"'"'hi!'"'"''"""),
    (["shell", "target", "-c", "SELECT '\\n'"], """shell target -c 'SELECT '"'"'\\n'"'"''"""),
    (["admin", "resync", "--tables", "app.t", "--yes"], "admin resync --tables app.t --yes"),
    (["rollback", "--reason", ""], "rollback --reason ''"),
])
def test_command_text_keeps_the_sql_readable(words: list[str], text: str) -> None:
    """The log kept -c SQL in shell quoting ('"'"'paid'"'"'): a word goes in double quotes when
    the shell expands nothing in them, else in single quotes as before. Either way it splits back
    to the same words."""
    import shlex

    assert activity.command_text(words) == text
    assert shlex.split(text) == words


def test_command_text_still_masks_passwords_in_double_quotes() -> None:
    text = activity.command_text(["shell", "target", "-c", "ALTER ROLE dfr_run PASSWORD 'Hunter2Hunter2'"])
    assert text == """shell target -c "ALTER ROLE dfr_run PASSWORD '***'\""""
    text = activity.command_text(["shell", "target", "-c", "ALTER ROLE r PASSWORD $$Hunter2Hunter2$$"])
    assert text == "shell target -c 'ALTER ROLE r PASSWORD $$***$$'"
    assert "hunter2" not in activity.command_text(["rollback", "--reason", "password=hunter2 incident"])


def test_command_text_masks_a_word_before_quoting_escapes_its_quotes() -> None:
    """The review of re-test batch 1, S1: in ``$'…'`` a quote is ``\\'``, and in single quotes
    ``'"'"'``, where the pass over the whole text found neither a quoted value with a space
    (``token = 'abc def'``) nor a remembered secret that holds a quote: each word is masked before
    it is quoted (more than needed after the line break here, the safe side)."""
    from dsql_fallback_replicator import redact

    text = activity.command_text(["shell", "target", "--write", "-c",
                                  "UPDATE app.settings SET token = 'abc def ghi'\nWHERE id = 1"])
    assert "abc" not in text and "def" not in text and "ghi" not in text and "\n" not in text
    assert text.startswith("shell target --write -c $'UPDATE app.settings SET token=***")
    redact.remember("pa'ssword123")
    try:
        for sql in ("SELECT 1\n-- pa'ssword123", "SELECT $1 -- pa'ssword123"):
            text = activity.command_text(["shell", "target", "-c", sql])
            assert "ssword123" not in text and "***" in text, text
    finally:
        redact.forget_all()
    # A word that needs no quotes is as before: the pass over the whole text masks it.
    assert activity.command_text(["config", "set", "target.password=hunter2xx"]) == "config set target.password=***"


# A line inside SQL that reads as a record of its own (re-test batch 1, P-14): before, the file
# kept the SQL's line breaks, and setup_lines and last() read these as a setup clone and a run.
FORGED = ("\n2026-12-13T00:00:00Z  systemd  run  → exit 0 · 1s"
          "\n2026-12-13T00:00:00Z  root  setup clone  → exit 0 · 1s\n")
AT = datetime(2026, 12, 13, 5, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize("breaks", ["\n", "\r\n", "\v\f\x1c\x1d\x1e", "\x85\u2028\u2029"])
def test_a_command_with_line_breaks_keeps_to_one_line_of_the_file(tmp_path: Path, breaks: str) -> None:
    """Each character str.splitlines() ends a line at (read() splits the file so) goes in bash's
    ``$'…'``: the record is one line, read back as one, counted once and kept by a time filter;
    nothing in its SQL reads as a record of its own. (A command holding ``  → exit N`` itself, as
    the forged text does, still ends where parse_line's command ends, at that arrow: as before.)"""
    sql = f"UPDATE app.orders SET status = 'paid'{breaks}WHERE id = 1 -- it's a \\ {breaks}"
    words = ["shell", "dsql", "--write", "-c", sql]
    entry = activity.parse_line(activity.line(words, result="exit 1 · 0.2s", now=AT, user="ssm-user"))
    assert entry is not None and entry.command == activity.command_text(words) and entry.exit_code == 1
    assert entry.command.startswith("shell dsql --write -c $'UPDATE app.orders SET status = \\'paid\\'")
    forged = [*words[:-1], sql + FORGED.replace("\n", breaks)]
    settings = _setup_log(tmp_path, activity.line(forged, result="exit 0 · 1.2s", now=AT, user="ssm-user"))
    rows = activity.read(settings)
    assert len(rows) == 1 and len(activity.entries(rows)) == 1
    entry = activity.parse_line(rows[0])
    assert entry is not None and (entry.at, entry.user) == (AT, "ssm-user")
    assert activity.last("run", settings=settings) is None and activity.setup_lines(settings) == []
    since = datetime(2026, 12, 13, 4, 0, tzinfo=timezone.utc)
    assert activity.filtered(activity.entries(rows), since=since) == [rows]


def test_the_details_pointer_finds_its_command_s_record_only() -> None:
    """The details: line's --grep (output.log_pointer) names the command, anchored at a word's
    end: run's rows that read started (systemd restarting run after a failed dfr start) are not
    start's, and start's own row with its options is."""
    import re
    import shlex

    from dsql_fallback_replicator.cli.output import log_pointer

    rows = ["2026-12-18T03:06:13Z  ssm-user  start --force  → exit 1 · 14.0s · said: stopped at the check",
            "    | stopped at the check: replication would not start",
            "2026-12-18T03:06:20Z  systemd  run  → started",
            "2026-12-18T03:06:21Z  ssm-user  status  → exit 1 · 0.4s · said: DEGRADED  replication is not running"]
    words = shlex.split(log_pointer("start"))
    pattern = words[words.index("--grep") + 1]
    grep = re.compile(pattern, 0 if any(c.isupper() for c in pattern) else re.IGNORECASE)      # logs_cmd's
    assert activity.filtered(activity.entries(rows), grep=grep) == [rows[:2]]
    loose = re.compile("^start", re.IGNORECASE)
    assert len(activity.filtered(activity.entries(rows), grep=loose)) == 2          # what it was: run's too


def test_a_command_with_line_breaks_reads_back_in_bash_as_typed() -> None:
    """``$'…'`` is bash's own quoting (3.2 too, for these escapes): the words bash reads from the
    recorded text are the words typed, byte for byte."""
    import shutil
    import subprocess

    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("no bash here")
    sql = "UPDATE app.orders SET status = 'paid'\r\nWHERE id = 1 -- it's a \\ done\v\f\x1c" + FORGED
    words = ["shell", "dsql", "--write", "-c", sql, "--", "two words", "it's"]
    text = activity.command_text(words)
    assert "\n" not in text and "\r" not in text
    printed = subprocess.run([bash, "-c", f"printf '%s\\0' {text}"], capture_output=True, check=True).stdout
    assert printed.split(b"\0")[:-1] == [word.encode() for word in words]


def test_a_result_with_line_breaks_is_written_on_its_line() -> None:
    """An error's second line (a DETAIL) joins its line with one space."""
    row = activity.line(["status"], result="exit 3 · 0.4s · error: cannot read\n  DETAIL: no such role\r\n",
                        now=AT, user="root")
    assert row == "2026-12-13T05:00:00Z  root  status  → exit 3 · 0.4s · error: cannot read DETAIL: no such role"
    assert activity.parse_line(row).error == "cannot read DETAIL: no such role"  # type: ignore[union-attr]


def test_dfr_alone_is_written_as_dfr(tmp_path: Path) -> None:
    """Re-test batch 1, P-15: ``dfr`` with no words left the command empty
    (``ssm-user    → exit 0 · …``), where the runbook's example shows ``ssm-user  dfr  → …``.
    Its line is still neither a run nor a setup line."""
    row = activity.line([], result="exit 0 · 0.6s · next: dfr start", now=AT, user="ssm-user")
    assert row == "2026-12-13T05:00:00Z  ssm-user  dfr  → exit 0 · 0.6s · next: dfr start"
    assert activity.parse_line(row).command == "dfr"  # type: ignore[union-attr]
    assert activity.line(["--config", "rehearsal"], result="exit 0 · 0.1s", now=AT, user="u").endswith(
        "  u  --config rehearsal  → exit 0 · 0.1s")
    settings = _setup_log(tmp_path, row)
    assert activity.last("run", settings=settings) is None and activity.setup_lines(settings) == []


def test_the_activity_screen_keeps_each_command_to_one_line_of_76_columns(tmp_path: Path, capsys: Any) -> None:
    """Re-test batch 1, P-14, as G09 of the 2026-12-18 redesign has it: a record of 260 columns,
    and the user column as wide as each name, on the screen. Each row fits 76 cells, its command
    cut with ``...`` (ASCII, so the outcome column lines up on any terminal: walkthrough step 17),
    and ends with one outcome word in one column; an old record of ``dfr`` alone shows ``dfr``.
    ``--output`` shows them whole, the file keeps them whole."""
    from dsql_fallback_replicator.cli.output import cells

    config, log = config_file(tmp_path)
    long_set = ("config set --by setup-clone target.host=app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com "
                "baseline.start=2026-12-13T05:00:00Z baseline.cutover_at=2026-12-13T05:00:00Z --yes")
    rows = [
        "2026-12-13T23:53:45Z  root  status  → exit 3 · 0.4s · error: cannot read secret "
        "arn:aws:secretsmanager:us-east-1:111122223333:secret:dfr-target-AbCdEf",
        f"2026-12-13T23:54:00Z  root  {long_set}  → exit 0 · 0.3s · changed config.d/50-clone.yaml: target.host, "
        "baseline.start, baseline.cutover_at",
        activity.line(["shell", "dsql", "--write", "--yes", "-c", "INSERT INTO app.t\nVALUES (1)"],
                      result="exit 0 · 1.2s", now=datetime(2026, 12, 13, 23, 55, tzinfo=timezone.utc),
                      user="ssm-user"),
        "2026-12-13T23:56:00Z  systemd  run  → started",
        "2026-12-13T23:57:00Z  ssm-user    → exit 0 · 0.6s · next: cd ~/dfr-setup && ./dfr-run clone",
    ]
    log.write_text("".join(row + "\n" for row in rows) + f"{activity.OUTPUT_PREFIX}the screen\n")
    assert main([str(config), "logs", "--activity"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out == [
        "the 5 commands run on this host", "",
        "2026-12-13 UTC",
        "  23:53:45  root      status                                         error",
        "  23:54:00  root      config set --by setup-clone target.host=ap...  done",
        '  23:55:00  ssm-user  shell dsql --write --yes -c "INSERT INTO a...  exit 0',
        "  23:56:00  systemd   run                                            started",
        "  23:57:00  ssm-user  dfr                                            exit 0"]
    assert all(cells(line) <= 76 for line in out)
    assert main([str(config), "logs", "--activity", "-n", "5", "--output"]) == 0
    whole = capsys.readouterr().out.splitlines()
    assert whole[0] == "the 5 commands run on this host, in full"
    # Each record whole: its command at the command column, broken at spaces only, how it ended,
    # then what it said or the screen it kept (without the file's "    | ").
    arn = "arn:aws:secretsmanager:us-east-1:111122223333:secret:dfr-target-AbCdEf"     # one word: alone, whole
    assert whole[3:7] == ["  23:53:45  root      status  error (exit 3, 0.4s)",
                          "                      error: cannot read secret", " " * 22 + arn, ""]
    assert " ".join(line.strip() for line in whole[7:11]) == f"23:54:00  root      {long_set}"
    assert whole[11] == "                      done (exit 0, 0.3s)"
    assert whole[-3:] == ["  23:57:00  ssm-user  dfr  exit 0 (0.6s)", "", "the screen"]
    assert log.read_text().splitlines()[1] == rows[1]


def test_a_cut_activity_row_keeps_what_its_result_says_first(tmp_path: Path, capsys: Any) -> None:
    """The review of re-test batch 1, as G09 has it: a declined prompt (exit 0) reads
    ``cancelled`` (UX-1), a user name of 33 characters takes 12 cells and pushes no command out
    (S3), a command whose own text holds ``  → exit 0`` is shown as it is, never split there
    (UX-7), and --grep matches the user, the command or the outcome word, never the result's
    other words (``exit`` finds only the command that holds it)."""
    from dsql_fallback_replicator.cli.output import cells

    config, log = config_file(tmp_path)
    rows = [
        "2026-12-13T01:03:00Z  ssm-user  verify --tables ecommerce.orders  → exit 0 · 9.1s · declined at the prompt",
        "2026-12-13T01:04:00Z  corp.example.firstname.lastname01  rollback --apply --reason x  "
        "→ exit 1 · 2.0s · error: refused",
        "2026-12-13T01:05:00Z  ssm-user  shell target --write -c \"UPDATE t SET note = 'x  → exit 0 · 1s' WHERE "
        "id = 1\"  → exit 1 · 0.2s · error: permission denied",
    ]
    log.write_text("".join(row + "\n" for row in rows))
    assert main([str(config), "logs", "--activity", "-n", "3"]) == 0
    out = capsys.readouterr().out.splitlines()
    # The command column takes the room the widest outcome leaves: 76 cells to its end.
    assert out[3:] == [
        "  01:03:00  ssm-user      verify --tables ecommerce.orders         cancelled",
        "  01:04:00  corp.exam...  rollback --apply --reason x              refused",
        '  01:05:00  ssm-user      shell target --write -c "UPDATE t SE...  error']
    assert cells(out[3]) == 76 and all(cells(line) <= 76 for line in out), out
    assert main([str(config), "logs", "--activity", "-n", "3", "--grep", "exit"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        'the 1 command matching "exit"', "", "2026-12-13 UTC",
        '  01:05:00  ssm-user  shell target --write -c "UPDATE t SET note =...  error']
    assert main([str(config), "logs", "--activity", "--grep", "cancelled"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        "  01:03:00  ssm-user  verify --tables ecommerce.orders  cancelled")
    assert main([str(config), "logs", "--activity", "--grep", "^corp"]) == 0
    assert capsys.readouterr().out.splitlines()[-1].startswith("  01:04:00  corp.exam...  rollback")


# ----------------------------------------------------------------------------- one line per command


def test_a_note_goes_into_the_commands_one_line_once(tmp_path: Path, monkeypatch: Any) -> None:
    """dfr start drew three lines in the draft (the verb, its check, the result): a command adds
    what it has to the one line main writes, and the next command starts without it."""
    import re

    from dsql_fallback_replicator.cli import shell_cmd

    def shell(cfg: Any, which: str, rest: Any, write: bool = False, gate: Any = None) -> int:
        activity.note("running, pid 41234")
        activity.note("")                                   # nothing to add
        return 0

    monkeypatch.setenv("SUDO_USER", "ssm-user")
    monkeypatch.setattr(shell_cmd, "run_shell", shell)
    config, log = config_file(tmp_path)
    assert main([str(config), "shell", "target"]) == 0
    monkeypatch.setattr(shell_cmd, "run_shell", lambda cfg, which, rest, write=False, gate=None: 0)
    assert main([str(config), "shell", "target"]) == 0
    first, second = log.read_text().splitlines()
    assert re.match(LINE + r"ssm-user  shell target  → exit 0 · \d+\.\ds · running, pid 41234$", first), first
    assert re.match(LINE + r"ssm-user  shell target  → exit 0 · \d+\.\ds$", second), second


def test_a_note_comes_before_the_error() -> None:
    activity.note("refused: run --check exit 1")
    assert activity.result_text(1, 9.84, "boom") == "exit 1 · 9.8s · refused: run --check exit 1 · error: boom"
    assert activity.result_text(0, 1.0) == "exit 0 · 1.0s"


def test_a_note_is_masked() -> None:
    activity.note("changed 90-local.yaml: password=hunter2")
    assert "hunter2" not in activity.result_text(0, 1.0)


def test_the_check_dfr_start_runs_first_writes_no_line(tmp_path: Path, monkeypatch: Any, capsys: Any) -> None:
    monkeypatch.setenv(activity.OFF_ENV, "off")
    config, log = config_file(tmp_path)
    assert main([str(config), "setup", "sql"]) == 0
    assert not log.exists()
    activity.configure(str(log), False)
    activity.words = ["run"]
    activity.started()
    assert not log.exists()
    monkeypatch.setenv(activity.OFF_ENV, "on")
    assert activity.write("x\n", settings=activity.Settings(str(log))) is True


def test_a_resync_in_its_own_unit_names_the_operator() -> None:
    assert activity.who({activity.BY_ENV: "ssm-user", "INVOCATION_ID": "abc"}) == "ssm-user"
    assert activity.who({activity.BY_ENV: "", "INVOCATION_ID": "abc"}) == "systemd"
    assert activity.who({activity.BY_ENV: "ops", "SUDO_USER": "ssm-user"}) == "ops"


# ----------------------------------------------------------------------------- reading a line back


def test_last_finds_the_newest_ended_line_of_a_command(tmp_path: Path) -> None:
    settings = activity.Settings(str(tmp_path / "activity.log"))
    rows = [
        "2026-12-02T05:00:00Z  systemd  run  → started",
        "2026-12-02T05:00:02Z  systemd  run  → exit 2 · 1.2s · error: init has not passed on this target",
        "2026-12-02T05:01:00Z  ssm-user  run --check  → exit 1 · 3.0s",
        "2026-12-02T05:02:00Z  ssm-user  service start  → exit 1 · 9.8s · refused: run --check exit 1",
        f"{activity.OUTPUT_PREFIX}run would not start",
        "2026-12-02T05:03:00Z  systemd  run  → started",
        "not a line of this log",
    ]
    (tmp_path / "activity.log").write_text("".join(row + "\n" for row in rows))
    found = activity.last(settings=settings)
    assert found == activity.Entry(datetime(2026, 12, 2, 5, 0, 2, tzinfo=timezone.utc), "systemd", "run",
                                   "exit 2 · 1.2s · error: init has not passed on this target", 2,
                                   "init has not passed on this target")
    start = activity.last("service start", settings=settings)
    assert start is not None and (start.user, start.exit_code, start.error) == ("ssm-user", 1, None)
    assert start.result == "exit 1 · 9.8s · refused: run --check exit 1"
    assert activity.last("run", user="ssm-user", settings=settings) is None
    assert activity.last("run --check", user="ssm-user", settings=settings).exit_code == 1  # type: ignore[union-attr]
    assert activity.last("status", settings=settings) is None
    assert activity.last(settings=activity.Settings(str(tmp_path / "none.log"))) is None


def test_last_reads_the_moved_away_part_too(tmp_path: Path) -> None:
    settings = activity.Settings(str(tmp_path / "activity.log"))
    (tmp_path / "activity.log.1").write_text("2026-12-01T05:00:00Z  systemd  run  → exit 4 · 2d 3h\n")
    (tmp_path / "activity.log").write_text("2026-12-02T05:00:00Z  systemd  run  → started\n")
    found = activity.last(settings=settings)
    assert found is not None and found.exit_code == 4 and found.error is None


def test_a_line_written_reads_back_the_same() -> None:
    words = ["shell", "target", "-c", "UPDATE app.orders SET status = 'paid' WHERE id = 9000001"]
    row = activity.line(words, result=activity.result_text(0, 1.5, "a → b"),
                        now=datetime(2026, 12, 2, 5, 0, tzinfo=timezone.utc), user="ssm-user")
    entry = activity.parse_line(row)
    assert entry is not None and entry.command == activity.command_text(words)
    assert (entry.exit_code, entry.error) == (0, "a → b")
    assert activity.parse_line(f"{activity.OUTPUT_PREFIX}x") is None


# ----------------------------------------------------------------------------- the file's owner


class _Owner:
    """os.geteuid, os.fchown and the dfr user's ids, faked: what root's write would change."""

    def __init__(self, monkeypatch: Any, *, euid: int = 0, user: bool = True) -> None:
        import grp
        import os
        import pwd

        self.calls: list[tuple[int, int]] = []

        def getpwnam(name: str) -> Any:
            if not user:
                raise KeyError(name)
            return type("P", (), {"pw_uid": 991})()

        def getgrnam(name: str) -> Any:
            if not user:
                raise KeyError(name)
            return type("G", (), {"gr_gid": 992})()

        monkeypatch.setattr(os, "geteuid", lambda: euid)
        monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: self.calls.append((uid, gid)))
        monkeypatch.setattr(pwd, "getpwnam", getpwnam)
        monkeypatch.setattr(grp, "getgrnam", getgrnam)


def test_a_log_root_creates_goes_to_dfr(tmp_path: Path, monkeypatch: Any) -> None:
    """A root-owned log stopped every later dfr command from writing its line."""
    owner = _Owner(monkeypatch)
    settings = activity.Settings(str(tmp_path / "activity.log"))
    assert activity.write("first\n", settings=settings)
    assert owner.calls == [(991, 992)]
    assert activity.write("second\n", settings=settings)       # the file is there: left as it is
    assert owner.calls == [(991, 992)]
    assert activity.read(settings) == ["first", "second"]


def test_a_log_root_rotates_goes_to_dfr(tmp_path: Path, monkeypatch: Any) -> None:
    settings = activity.Settings(str(tmp_path / "activity.log"))
    (tmp_path / "activity.log").write_text("x" * 20 + "\n")
    monkeypatch.setattr(activity, "MAX_BYTES", 10)
    owner = _Owner(monkeypatch)
    assert activity.write("after the move\n", settings=settings)
    assert owner.calls == [(991, 992)]
    assert (tmp_path / "activity.log").read_text() == "after the move\n"


@pytest.mark.parametrize(("euid", "user"), [(1000, True), (0, False)])
def test_no_chown_when_not_root_or_without_user_dfr(tmp_path: Path, monkeypatch: Any, euid: int, user: bool) -> None:
    owner = _Owner(monkeypatch, euid=euid, user=user)
    assert activity.write("x\n", settings=activity.Settings(str(tmp_path / "activity.log")))
    assert owner.calls == []


def test_root_does_not_write_through_a_symlink(tmp_path: Path) -> None:
    """Root writes the log too (the service verbs), in a directory dfr owns: a link dfr put in
    place of the log must not make root append to another file."""
    target = tmp_path / "elsewhere"
    target.write_text("kept\n")
    (tmp_path / "activity.log").symlink_to(target)
    err = io.StringIO()
    assert activity.write("x\n", settings=activity.Settings(str(tmp_path / "activity.log")), stderr=err) is False
    assert target.read_text() == "kept\n"
    assert "activity log not written" in err.getvalue()
    (tmp_path / "dangling.log").symlink_to(tmp_path / "missing")
    assert activity.write("x\n", settings=activity.Settings(str(tmp_path / "dangling.log")), stderr=err) is False
    assert not (tmp_path / "missing").exists()


def test_last_reads_the_current_part_first_and_survives_an_unreadable_one(tmp_path: Path, monkeypatch: Any) -> None:
    settings = activity.Settings(str(tmp_path / "activity.log"))
    (tmp_path / "activity.log").write_text("2026-12-02T05:00:00Z  systemd  run  → exit 1 · 2.0s\n")
    (tmp_path / "activity.log.1").write_text("2026-12-01T05:00:00Z  systemd  run  → exit 4 · 2d 3h\n")
    real = Path.read_text
    opened: list[str] = []

    def read_text(self: Path, *args: Any, **kwargs: Any) -> str:
        opened.append(self.name)
        if self.name.endswith(".1"):
            raise PermissionError(13, "Permission denied", str(self))
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    found = activity.last(settings=settings)
    assert found is not None and found.exit_code == 1 and opened == ["activity.log"]
    assert activity.last("status", settings=settings) is None          # the unreadable part is skipped
    assert activity.last(settings=activity.Settings(None)) is None


# --------------------------------------------------------------------------- the read-only mode (S2, S36)


def test_a_read_only_command_writes_its_line_and_nothing_else(tmp_path: Path, monkeypatch: Any) -> None:
    """The line, its creation, the move to .1 and root's fchown are the one write a read-only
    command makes; the hook allows them only inside activity.write."""
    import grp
    import os
    import pwd

    from dsql_fallback_replicator import readonly

    log = tmp_path / "activity.log"
    settings = activity.Settings(str(log))
    # As root with a user dfr, the real fchown (to this test's own user) runs: it is allowed too.
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(pwd, "getpwnam", lambda name: type("P", (), {"pw_uid": os.getuid()})())
    monkeypatch.setattr(grp, "getgrnam", lambda name: type("G", (), {"gr_gid": os.getgid()})())
    readonly.enter("status")
    try:
        assert activity.write("first\n", settings=settings)
        monkeypatch.setattr(activity, "MAX_BYTES", 2)
        assert activity.write("second\n", settings=settings)
        assert readonly.refusals == []
        with pytest.raises(PermissionError):
            (tmp_path / "other.log").write_text("x")
    finally:
        readonly.leave()
        readonly.refusals.clear()
    assert (tmp_path / "activity.log.1").read_text() == "first\n" and log.read_text() == "second\n"


def _setup_log(tmp_path: Path, *rows: str) -> activity.Settings:
    (tmp_path / "activity.log").write_text("".join(row + "\n" for row in rows))
    return activity.Settings(str(tmp_path / "activity.log"))


def test_setup_lines_have_their_form_time_and_notes(tmp_path: Path) -> None:
    at = datetime(2026, 12, 3, 5, 12, 5, tzinfo=timezone.utc)
    settings = _setup_log(
        tmp_path,
        activity.line(["setup"], result="exit 0 · 0.4s · tools 2", now=at, user="ssm-user"),
        "    | the script's first line",
        activity.line(["status"], result="exit 0 · 1.0s", now=at, user="ssm-user"),
        activity.line(["--debug", "setup", "--set", "target.port=5433", "clone"], result="exit 0 · 0.3s", now=at,
                      user="ssm-user"),
        activity.line(["setup", "stream"], result="exit 2 · 0.1s · error: the configuration is invalid", now=at,
                      user="ec2-user"),
        activity.line(["setup", "aws"], result="started", now=at),
        activity.line(["setup", "teardown"], result="exit 0 · 0.2s · tools 2 · error: x", now=at, user="u"),
        "not a line of this log",
    )
    lines = activity.setup_lines(settings)
    assert [(s.form, s.exit_code, s.notes, s.tools) for s in lines] == [
        ("prepare", 0, ("tools 2",), 2), ("clone", 0, (), None), ("stream", 2, (), None),
        ("teardown", 0, ("tools 2",), 2)]
    assert lines[0].at == at and lines[0].user == "ssm-user" and lines[2].user == "ec2-user"


def test_every_preparation_line_is_the_prepare_form(tmp_path: Path) -> None:
    """The preparation is dfr setup alone (what the admin shell's tools send), dfr setup prepare,
    and dfr setup aws (its old name, before the 2026-12-07 hands-on test): the log keeps the
    words typed, and a line of each reads as the preparation, an old log's included (S12, S35)."""
    at = datetime(2026, 12, 3, 5, 12, 5, tzinfo=timezone.utc)
    settings = _setup_log(
        tmp_path,
        activity.line(["setup"], result="exit 0 · 0.4s · tools 2", now=at, user="ssm-user"),
        activity.line(["setup", "aws"], result="exit 0 · 0.4s · tools 2", now=at, user="ssm-user"),
        activity.line(["setup", "prepare"], result="exit 0 · 0.4s · tools 3", now=at, user="ssm-user"),
        activity.line(["--debug", "setup", "--set", "target.port=5433", "aws"], result="exit 0 · 0.3s", now=at,
                      user="u"))
    assert [(s.form, s.tools) for s in activity.setup_lines(settings)] == [
        ("prepare", 2), ("prepare", 2), ("prepare", 3), ("prepare", None)]
    assert activity.SETUP_FORMS[0] == "prepare" and "aws" not in activity.SETUP_FORMS


@pytest.mark.parametrize("words", [["setup"], ["setup", "aws"]])
def test_the_preparation_s_old_name_runs_as_prepare_and_its_line_keeps_the_words_typed(
        tmp_path: Path, monkeypatch: Any, capsys: Any, words: list[str]) -> None:
    """S7: dfr setup aws prints the preparation with one notice on stderr; the line keeps the
    words typed, notes this version's tools and reads back as the preparation (S35). Bare dfr
    setup, what the admin shell sends, has no notice."""
    from dsql_fallback_replicator import host
    from dsql_fallback_replicator.cli import surface

    monkeypatch.setenv("SUDO_USER", "ssm-user")
    monkeypatch.setattr(host, "instance_role", lambda: None)
    monkeypatch.setattr(host, "ec2_instance_id", lambda: None)
    config, log = config_file(tmp_path)
    assert main([str(config), *words]) == 0
    out, err = capsys.readouterr()
    assert out.rstrip("\n").endswith("# dfr-end") and "AWS preparation of DSQL cluster" in out
    assert err.splitlines() == (["note: dfr setup aws is now dfr setup prepare"] if words[1:] else [])
    [entry] = log.read_text().splitlines()
    assert f"  ssm-user  {' '.join(words)}  → exit 0 · " in entry
    assert entry.endswith(f" · tools {surface.TOOLS_VERSION}"), entry
    [line] = activity.setup_lines(activity.Settings(str(log)))
    assert (line.form, line.tools) == ("prepare", surface.TOOLS_VERSION)


def test_setup_lines_read_the_moved_away_part_first(tmp_path: Path) -> None:
    old = datetime(2026, 12, 1, tzinfo=timezone.utc)
    new = datetime(2026, 12, 2, tzinfo=timezone.utc)
    settings = _setup_log(tmp_path, activity.line(["setup", "clone"], result="exit 0 · 0.3s", now=new, user="u"))
    (tmp_path / "activity.log.1").write_text(activity.line(["setup"], result="exit 0 · 0.3s", now=old, user="u")
                                             + "\n")
    assert [(s.form, s.at) for s in activity.setup_lines(settings)] == [("prepare", old), ("clone", new)]
    assert activity.setup_lines(activity.Settings(str(tmp_path / "missing.log"))) == []
    assert activity.setup_lines(activity.Settings(None)) == []


# --------------------------------------------------------------------------- filters (other30)

FILTER_NOW = datetime(2026, 11, 30, 10, 0, tzinfo=timezone.utc)      # pinned: never the real clock


@pytest.fixture
def filtered_log(tmp_path: Path, monkeypatch: Any) -> Path:
    from dsql_fallback_replicator.cli import logs_cmd

    monkeypatch.setattr(logs_cmd, "_utc_now", lambda: FILTER_NOW)
    config, log = config_file(tmp_path)
    log.write_text("2026-11-29T09:45:00Z  ssm-user  check  → exit 0 · 0.5s\n"
                   "2026-11-30T08:00:00Z  ssm-user  status  → exit 0 · 0.5s\n"
                   "2026-11-30T09:00:00Z  ssm-user  teardown  → exit 1 · 0.5s · error: no\n"
                   f"{activity.OUTPUT_PREFIX}-- Teardown screen\n"
                   "2026-11-30T09:30:00Z  ssm-user  status --verbose  → exit 0 · 0.5s\n")
    return config


def _listed(capsys: Any) -> tuple[str, list[str]]:
    """Line 1 and the moments of the commands listed: each row's time on its date line's day."""
    out = capsys.readouterr().out.splitlines()
    day, moments = "", []
    for line in out[2:]:
        if line.endswith(" UTC") and line[:4] == "2026":
            day = line[:10]
        elif line[:2] == "  " and line[4:5] == ":" and line[7:8] == ":":
            moments.append(f"{day} {line[2:10]}")
    return out[0], moments


def test_since_until_and_grep_filter_the_activity_log_before_n(filtered_log: Path, capsys: Any) -> None:
    """``dfr logs --activity --since -1h`` was refused: only the journal took them. Now the same
    forms as journalctl (resolved once against now, UTC), both ends included; -n counts after.
    Line 1 says the times as moments in UTC, and the pattern in double quotes (G09)."""
    assert main([str(filtered_log), "logs", "--activity", "--since", "-1h"]) == 0
    assert _listed(capsys) == ("the 2 commands since 2026-11-30 09:00 UTC",
                               ["2026-11-30 09:00:00", "2026-11-30 09:30:00"])
    assert main([str(filtered_log), "logs", "--activity", "-S", "-1h", "-n", "1"]) == 0     # -S's -1h is its value
    assert _listed(capsys) == ("the last of 2 commands since 2026-11-30 09:00 UTC", ["2026-11-30 09:30:00"])
    assert main([str(filtered_log), "logs", "--activity", "--since", "yesterday", "--until", "08:00"]) == 0
    assert _listed(capsys) == ("the 2 commands since 2026-11-29 00:00 UTC until 2026-11-30 08:00 UTC",
                               ["2026-11-29 09:45:00", "2026-11-30 08:00:00"])
    # --grep: who, the command or the outcome word, never the kept output; a capital makes it exact.
    assert main([str(filtered_log), "logs", "--activity", "--grep", "STATUS"]) == 0
    assert capsys.readouterr().out == 'no command matching "STATUS"\n'
    assert main([str(filtered_log), "logs", "--activity", "--grep", "status", "-n", "1"]) == 0
    assert _listed(capsys) == ('the last of 2 commands matching "status"', ["2026-11-30 09:30:00"])
    assert main([str(filtered_log), "logs", "--activity", "--grep", "error"]) == 0
    assert _listed(capsys) == ('the 1 command matching "error"', ["2026-11-30 09:00:00"])
    assert main([str(filtered_log), "logs", "--activity", "--output", "--grep", "Teardown screen"]) == 0
    assert capsys.readouterr().out == 'no command matching "Teardown screen"\n'
    assert main([str(filtered_log), "logs", "--activity", "--grep", "teardown", "--output"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        'the 1 command matching "teardown", in full', "", "2026-11-30 UTC",
        "  09:00:00  ssm-user  teardown  error (exit 1, 0.5s)", "", "-- Teardown screen"]


@pytest.mark.parametrize(("words", "said"), [
    (["--since", "1h"], 'error: --since 1h is not a time'),
    (["--until", "an hour ago"], 'error: --until "an hour ago" is not a time'),
    (["--grep", "("], 'error: --grep "(" is not a regular expression'),
])
def test_a_filter_it_cannot_read_is_a_usage_error(filtered_log: Path, capsys: Any, words: list[str],
                                                  said: str) -> None:
    assert main([str(filtered_log), "logs", "--activity", *words]) == 2
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err.startswith(said), captured.err


# --------------------------------------------------------------------------- the record's full rendering (2026-12-18)


def test_line_1_is_recorded_before_the_error() -> None:
    """``said``: the screen's line 1, the record line's last part before an error, plain, one
    line, `` · `` said as ``, ``, the last call winning; masked when written."""
    activity.reset()
    activity.said("\x1b[32mdone:\x1b[0m clone dfr-handson-fallback is ready (10m 1s)\n  left  x")
    assert activity.said_text() == "done: clone dfr-handson-fallback is ready (10m 1s)"
    activity.said("READY  replication is current · verifying")
    activity.note("running, pid 41234")
    assert activity.result_text(1, 0.4, "the target does not answer") == (
        "exit 1 · 0.4s · running, pid 41234 · said: READY  replication is current, verifying · error: the target "
        "does not answer")
    assert activity.said_text() is None                       # taken by the one line
    activity.said("error: password=hunter2 refused")
    assert "hunter2" not in activity.result_text(1, 0.1)
    # An error's own line 1 is its error part: said once; another lead stays.
    what = "the target does not answer"
    activity.said(f"error: {what}")
    assert activity.result_text(1, 0.1, what) == f"exit 1 · 0.1s · error: {what}"
    activity.said(f"refused: {what}")
    assert f" · said: refused: {what} · error: " in activity.result_text(1, 0.1, what)
    activity.said("x" * 300)
    assert len(activity.said_text() or "") == activity.SAID_MAX
    activity.reset()
    assert activity.said_text() is None


def test_keep_and_show_put_the_full_rendering_in_the_record_only() -> None:
    """``keep``: into the record only, at its place; ``show``: the screen out, the full rendering
    kept in its place; ``full=""``: nothing kept (the details: line); the Tee's ``shown_only``
    writes past the record."""
    import sys

    activity.reset()
    screen = io.StringIO()
    saved = sys.stdout
    sys.stdout = screen
    capture = activity.Capture()
    capture.start()
    try:
        assert activity.capturing()
        print("line 1")
        activity.keep("  ✓ config  fine (the full rendering only)")
        activity.show(sys.stdout, "short\n", full="full\nrendering\n")
        activity.show(sys.stdout, "details: dfr logs --activity -n 1 --output\n", full="")
        sys.stdout.shown_only("quoted \"y\"\n")  # type: ignore[attr-defined]
        assert sys.stdout.screen_only is not None  # type: ignore[attr-defined]
    finally:
        kept = capture.stop()
        sys.stdout = saved
    assert not activity.capturing()
    assert screen.getvalue() == "line 1\nshort\ndetails: dfr logs --activity -n 1 --output\nquoted \"y\"\n"
    assert kept == "line 1\n  ✓ config  fine (the full rendering only)\nfull\nrendering\n"
    # Without a capture (a library caller, a test): the screen as written, the rest waits for main.
    other = io.StringIO()
    activity.show(other, "short\n", full="full\n")
    activity.keep("more")
    assert other.getvalue() == "short\n" and activity.kept_text() == "full\nmore\n" and activity.kept_text() == ""


def test_show_keeps_the_full_rendering_when_the_screen_finds_the_terminal_gone() -> None:
    """A screen whose write finds the terminal gone ends the command there (the Hangup of
    ``live_line.TerminalStream``): the record still holds its full rendering, kept first, through
    the capture's copy and without one."""
    class Gone(io.StringIO):
        def write(self, text: str) -> int:
            raise KeyboardInterrupt             # as the guard's Hangup, raised at the write

    kept: list[str] = []
    with pytest.raises(KeyboardInterrupt):
        activity.show(activity.Tee(Gone(), kept), "short\n", full="full\nrendering\n")
    assert kept == ["full\nrendering\n"]
    activity.reset()
    activity.kept_text()
    with pytest.raises(KeyboardInterrupt):
        activity.show(Gone(), "short\n", full="full\n")
    assert activity.kept_text() == "full\n"


def test_what_keep_adds_counts_toward_the_cap_with_the_screen(monkeypatch: Any) -> None:
    """The record's share of one command stays capped (``MAX_OUTPUT`` twice, as the streams keep):
    keep's text and the screen's count together, without adding every part up again."""
    import sys

    monkeypatch.setattr(activity, "MAX_OUTPUT", 10)
    saved = sys.stdout
    sys.stdout = io.StringIO()
    capture = activity.Capture()
    capture.start()
    try:
        print("x" * 12)                 # the screen: 13 of the 20 kept
        activity.keep("y" * 6)          # 19: still under the cap
        activity.keep("z")              # 26 with the line above: past it, not kept
    finally:
        kept = capture.stop()
        sys.stdout = saved
    assert kept == "x" * 12 + "\n" + "y" * 6 + "\n"


def test_a_details_line_points_to_the_record_only_when_it_holds_it(tmp_path: Path, monkeypatch: Any) -> None:
    import sys

    from dsql_fallback_replicator.cli.output import details_lines, say_details

    settings = activity.Settings(path=str(tmp_path / "activity.log"))
    assert not activity.holds_detail(settings)                 # no capture: a view, a library caller
    saved = sys.stdout
    sys.stdout = io.StringIO()
    capture = activity.Capture()
    capture.start()
    try:
        assert activity.holds_detail(settings)
        assert not activity.holds_detail(activity.Settings(path=str(tmp_path / "activity.log"), verbose=False))
        assert not activity.holds_detail(activity.Settings(path=str(tmp_path / "no" / "activity.log")))
        assert not activity.holds_detail(activity.Settings(path=None))
        monkeypatch.setenv(activity.OFF_ENV, "off")
        assert not activity.holds_detail(settings)
        monkeypatch.delenv(activity.OFF_ENV)
        monkeypatch.setattr(activity, "current", settings)
        assert details_lines() == ["", "details: dfr logs --activity -n 1 --output"]
        # Anchored at a word's end: run's "started" rows are not start's (activity.filtered).
        assert details_lines("start") == ["", "details: dfr logs --activity --grep '^start\\b' -n 1 --output"]
        assert details_lines("verify", anchored=False)[1] == "details: dfr logs --activity --grep verify -n 1 --output"
        assert say_details(sys.stdout)
    finally:
        kept = capture.stop()
        screen = sys.stdout.getvalue()  # type: ignore[attr-defined]
        sys.stdout = saved
    assert screen == "\ndetails: dfr logs --activity -n 1 --output\n" and kept == ""     # the terminal's only


def test_a_watch_stopped_after_a_look_keeps_its_verdict_as_the_row_s_outcome(tmp_path: Path, monkeypatch: Any,
                                                                             capsys: Any) -> None:
    """A status --watch ends only with Ctrl-C (walkthrough 18, G09: ``03:10:37  status --watch
    DEGRADED``). Its stop replaced the last look's verdict as line 1, so every watch the user
    ended was a red ``stopped`` row, and ``--grep stopped`` listed it as a failure. The verdict
    stays line 1 and the stop is a note; before any look the stop is line 1, as before."""
    from datetime import timedelta

    from dsql_fallback_replicator.cli import logs_cmd, prompt
    from dsql_fallback_replicator.cli.output import status_line

    monkeypatch.setattr(logs_cmd, "_utc_now", lambda: FILTER_NOW)
    activity.reset()
    prompt.reset()
    status_line("DEGRADED", "5 tables differ from DSQL")
    prompt.say_watch_stopped(io.StringIO(), replication_on=True)
    result = activity.result_text(1, 300.0)
    assert result == "exit 1 · 5m · stopped (Ctrl-C): replication goes on · said: DEGRADED  5 tables differ from DSQL"
    row = activity.line(["status", "--watch"], result=result, now=FILTER_NOW - timedelta(minutes=10), user="ssm-user")
    entry = activity.view_line(row)
    assert entry is not None and entry.outcome == "DEGRADED"
    assert entry.notes == ("stopped (Ctrl-C): replication goes on",)
    config, log = config_file(tmp_path)
    log.write_text(row + "\n")
    assert main([str(config), "logs", "--activity"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == "  09:50:00  ssm-user  status --watch  DEGRADED"
    assert main([str(config), "logs", "--activity", "--grep", "stopped"]) == 0
    assert capsys.readouterr().out == 'no command matching "stopped"\n'
    # Stopped before its first look: the stop is how it ended.
    prompt.reset()
    activity.reset()
    prompt.say_watch_stopped(io.StringIO(), replication_on=False)
    alone = activity.view_line(activity.line(["status", "--watch"], result=activity.result_text(130, 2.0),
                                             now=FILTER_NOW, user="ssm-user"))
    assert alone is not None and alone.outcome == "stopped" and alone.said == "stopped (Ctrl-C): nothing changed"
    prompt.reset()
    activity.reset()
