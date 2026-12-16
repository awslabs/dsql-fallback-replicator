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
    [entry] = log.read_text().splitlines()
    assert code != 0 and f"admin dlq  → exit {code} · " in entry, (entry, err)
    assert entry.endswith(" · error: " + err.splitlines()[0].removeprefix("error: ")), (entry, err)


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
    assert kept == printed.splitlines() and kept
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
    (("configure",), False, True, False), (("config", "set"), False, True, False), (("verify",), False, True, False),
    (("config", "set-password"), False, False, False), (("shell",), False, False, False),
    (("run",), False, False, False),
])
def test_which_screens_the_log_keeps(path: tuple[str, ...], default: bool, every: bool, none: bool) -> None:
    """activity_log_verbose null (the default) keeps the screens of the commands that make the
    day's record; true every write's; false none; never set-password's, a shell's or run's own
    (batch B's D20)."""
    for verbose, kept in ((None, default), (True, every), (False, none)):
        assert activity.keeps_output(path, settings=activity.Settings(verbose=verbose)) is kept, (path, verbose)
    assert activity.Settings().verbose is None and activity.current.verbose is None
    # run --reset-crash-limit is a person's command, kept with true as before; run itself never.
    assert activity.keeps_output(("run",), settings=activity.Settings(verbose=True), reset_crash_limit=True)
    assert not activity.keeps_output(("run",), settings=activity.Settings(verbose=None), reset_crash_limit=True)
    assert set(activity.RECORDED).isdisjoint(activity.NEVER_KEPT)


def test_by_default_a_rollback_keeps_its_screen_and_config_set_does_not(tmp_path: Path, capsys: Any,
                                                                         monkeypatch: Any) -> None:
    """The default (activity_log_verbose absent) through main: the record command's screen is under
    its line, masked and without colors, the 256 KiB cap holds; a config set's line stands alone."""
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
    kept = [row for row in lines[1:] if row.startswith(activity.OUTPUT_PREFIX)]
    assert kept[0] == f"{activity.OUTPUT_PREFIX}rollback would refuse: password=*** in the reason"
    assert "hunter2" not in log.read_text() and "\x1b" not in log.read_text()
    assert kept[-1].startswith(f"{activity.OUTPUT_PREFIX}… ") and kept[-1].endswith(" more characters not kept")
    assert " config set target.port=5433  → exit 0" in lines[-1]        # its line, nothing under it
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
    # S20 (the 2026-12-07 output review): it counts commands, keeps to 76 columns (the path on its
    # own line here), and shows each time as a person reads it; the file keeps its own form.
    assert out[:2] == ["Activity on this host: the last 2 of 6 commands", f"  ({log})"]
    assert out[2] == "2026-11-30 09:04:00 UTC  ssm-user  status  → exit 0 · 0.5s"
    assert out[3].startswith("2026-11-30 09:09:00 UTC  ssm-user  setup sql")
    assert log.read_text().startswith("2026-11-30T09:00:00Z  ")
    # The same view with --output: its -n kept (the review of re-test batch 1, UX-2).
    assert out[-1] == "More: dfr logs --activity -n 2 --output (the screen output kept for some)"
    assert main([str(config), "activity", "--last", "1", "--output"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == f"{activity.OUTPUT_PREFIX}-- dsql-fallback-replicator"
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
    """Re-test batch 1, P-14: a record of 260 columns, and the user column as wide as each name,
    on the screen. Each row fits 76 cells (cut with ``…``: the command keeps its first word and
    the rest of the result its first, then the command has the room before the result), keeps
    ``→ exit N · T``, and starts its command in one column; an old record of ``dfr`` alone shows
    ``dfr``. ``--output`` shows them whole, the file keeps them whole."""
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
    shown = [line for line in out if line.startswith("2026-")]
    assert len(shown) == 5 and all(cells(line) <= 76 for line in shown), shown
    assert all("  → exit " in line or line.endswith("  → started") for line in shown)
    # The user padded to the widest shown (ssm-user): every command starts in column 35.
    assert all(line[23:25] == "  " and line[33:35] == "  " and line[35] != " " for line in shown)
    assert shown[0] == "2026-12-13 23:53:45 UTC  root      status  → exit 3 · 0.4s · error: can…"
    assert shown[1] == "2026-12-13 23:54:00 UTC  root      config…  → exit 0 · 0.3s · changed…"
    assert shown[2] == "2026-12-13 23:55:00 UTC  ssm-user  shell dsql --write -…  → exit 0 · 1.2s"
    assert shown[3] == "2026-12-13 23:56:00 UTC  systemd   run  → started"
    assert shown[4] == "2026-12-13 23:57:00 UTC  ssm-user  dfr  → exit 0 · 0.6s · next: cd ~/df…"
    assert out[-1] == "More: dfr logs --activity --output (whole lines, and any screen output kept)"
    assert main([str(config), "logs", "--activity", "--output"]) == 0
    whole = capsys.readouterr().out.splitlines()
    assert f"2026-12-13 23:54:00 UTC  root  {long_set}  → exit 0 · 0.3s · changed" in "\n".join(whole)
    assert whole[-1] == f"{activity.OUTPUT_PREFIX}the screen" and not whole[-1].startswith("More:")
    assert log.read_text().splitlines()[1] == rows[1]


def test_a_cut_activity_row_keeps_what_its_result_says_first(tmp_path: Path, capsys: Any) -> None:
    """The review of re-test batch 1: a declined prompt (exit 0) kept its ``declined`` (UX-1), a
    user name of 33 characters takes 12 cells and pushes no command out (S3), a command whose
    own text holds ``  → exit 0`` is shown as it is, never split there (UX-7), and the More line
    keeps the view's -n and --grep (UX-2)."""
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
    assert main([str(config), "logs", "--activity", "-n", "3", "--grep", "exit"]) == 0
    out = capsys.readouterr().out.splitlines()
    shown = [line for line in out if line.startswith("2026-")]
    assert all(cells(line) <= 76 for line in shown), shown
    assert shown[0] == "2026-12-13 01:03:00 UTC  ssm-user      verify…  → exit 0 · 9.1s · decl…"
    assert shown[1] == "2026-12-13 01:04:00 UTC  corp.examp…  rollback…  → exit 1 · 2.0s · er…"
    assert shown[2] == "2026-12-13 01:05:00 UTC  ssm-user  shell target --write -c \"UPDATE t SET n…"
    assert out[-1] == "More: dfr logs --activity -n 3 --grep exit --output"
    assert main([str(config), "logs", "--activity", "--grep", "declined"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[-2] == "2026-12-13 01:03:00 UTC  ssm-user  verify…  → exit 0 · 9.1s · declined…"
    assert out[-1] == "More: dfr logs --activity --grep declined --output"
    from argparse import Namespace

    from dsql_fallback_replicator.cli.commands import _activity_more

    typed = Namespace(lines=None, since="-1h", until="2026-12-13 05:00", grep="exit [12]")
    assert _activity_more(typed, "(x)") == ('More: dfr logs --activity --since=-1h --until "2026-12-13 05:00" '
                                            '--grep "exit [12]" --output')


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
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "_utc_now", lambda: FILTER_NOW)
    config, log = config_file(tmp_path)
    log.write_text("2026-11-29T09:45:00Z  ssm-user  check  → exit 0 · 0.5s\n"
                   "2026-11-30T08:00:00Z  ssm-user  status  → exit 0 · 0.5s\n"
                   "2026-11-30T09:00:00Z  ssm-user  teardown  → exit 1 · 0.5s · error: no\n"
                   f"{activity.OUTPUT_PREFIX}-- Teardown screen\n"
                   "2026-11-30T09:30:00Z  ssm-user  status --verbose  → exit 0 · 0.5s\n")
    return config


def _listed(capsys: Any) -> tuple[str, list[str]]:
    """The header (its lines joined, the path left out) and the times of the commands listed."""
    out = capsys.readouterr().out.splitlines()
    head = " ".join(line.strip() for line in out[:out.index(next(line for line in out if line.startswith("  (")))])
    return head, [line[:23] for line in out if line[:4] == "2026"]


def test_since_until_and_grep_filter_the_activity_log_before_n(filtered_log: Path, capsys: Any) -> None:
    """``dfr logs --activity --since -1h`` was refused: only the journal took them. Now the same
    forms as journalctl (resolved once against now, UTC), both ends included; -n counts after."""
    assert main([str(filtered_log), "logs", "--activity", "--since", "-1h"]) == 0
    assert _listed(capsys) == ("Activity on this host: the last 2 of 2 commands since 09:00 UTC",
                               ["2026-11-30 09:00:00 UTC", "2026-11-30 09:30:00 UTC"])
    assert main([str(filtered_log), "logs", "--activity", "-S", "-1h", "-n", "1"]) == 0     # -S's -1h is its value
    assert _listed(capsys)[1] == ["2026-11-30 09:30:00 UTC"]
    assert main([str(filtered_log), "logs", "--activity", "--since", "yesterday", "--until", "08:00"]) == 0
    head, rows = _listed(capsys)
    assert rows == ["2026-11-29 09:45:00 UTC", "2026-11-30 08:00:00 UTC"] and " until 08:00 UTC" in head
    # --grep: the command's line, its kept output too with --output; a capital makes it exact.
    assert main([str(filtered_log), "logs", "--activity", "--grep", "STATUS"]) == 0
    assert capsys.readouterr().out.startswith('no command matching STATUS in\n')
    assert main([str(filtered_log), "logs", "--activity", "--grep", "status", "-n", "1"]) == 0
    assert _listed(capsys) == ("Activity on this host: the last 1 of 2 commands matching status",
                               ["2026-11-30 09:30:00 UTC"])
    assert main([str(filtered_log), "logs", "--activity", "--output", "--grep", "Teardown screen"]) == 0
    assert _listed(capsys)[1] == ["2026-11-30 09:00:00 UTC"]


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
