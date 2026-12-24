# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Errors at the command line (§3.12): as JSON with --json, a status usage error that is no
verdict, driver and file errors explained instead of "unexpected internal error", and the bug
report asked for only for a real bug."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import mysql.connector
import psycopg
import pytest

from dsql_fallback_replicator import logs
from dsql_fallback_replicator.apply.errors import explain
from dsql_fallback_replicator.cli import commands, status_cmd
from dsql_fallback_replicator.cli.main import command_words, main, parse_args
from dsql_fallback_replicator.cli.output import is_copy_marker
from dsql_fallback_replicator.cli.report import from_json
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.exit_codes import ExitCode, StatusExitCode

from .runnable_checks import problems


# --------------------------------------------------------------------------- --json errors as JSON


@pytest.mark.parametrize(("words", "command", "code"), [
    (["init", "--json"], "init", ExitCode.CONFIG_ERROR),
    (["verify", "--json"], "verify", ExitCode.CONFIG_ERROR),
    (["status", "--json"], "status", StatusExitCode.UNAVAILABLE),
    (["run", "--check", "--json"], "run --check", ExitCode.CONFIG_ERROR),
])
def test_a_json_command_writes_its_error_as_json(words: list[str], command: str, code: int, tmp_path: Path,
                                                 capsys: pytest.CaptureFixture[str]) -> None:
    missing = str(tmp_path / "missing.yaml")
    assert main([missing, *words]) == code
    out, err = capsys.readouterr()
    document = json.loads(out)
    assert document["ok"] is False and document["exit_code"] == code
    assert document["command"] == command and document["config"] == missing
    assert document["error"]["kind"] == "config" and "does not exist" in document["error"]["what"]
    # The text block still goes to stderr, for the person.
    assert err.startswith("error: ") and "does not exist" in err
    # dfr start reads run --check's document back (service_cmd).
    if command == "run --check":
        assert from_json(document).verdict_line.startswith("replication would not start: ")


def test_without_json_nothing_goes_to_stdout(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main([str(tmp_path / "missing.yaml"), "init"]) == ExitCode.CONFIG_ERROR
    out, err = capsys.readouterr()
    assert out == "" and err.startswith("error: ")


def test_the_command_words_name_the_command() -> None:
    assert command_words(parse_args(["c.yaml", "run", "--check"])) == "run --check"
    assert command_words(parse_args(["c.yaml", "run", "--dry-run"])) == "run --dry-run"
    assert command_words(parse_args(["c.yaml", "admin", "checkpoint", "reset", "--all"])) == "admin checkpoint reset"
    # The new names, a bare noun without its hidden action, the shell's side; "" for dfr alone.
    assert command_words(parse_args(["c.yaml", "config", "check", "--json"])) == "config"
    assert command_words(parse_args(["c.yaml", "config", "set", "a.b=1"])) == "config set"
    assert command_words(parse_args(["c.yaml", "service", "start"])) == "start"
    assert command_words(parse_args(["c.yaml", "tables"])) == "status"
    assert command_words(parse_args(["c.yaml", "admin", "dlq", "list"])) == "admin dlq"
    assert command_words(parse_args(["c.yaml", "admin", "dlq", "purge", "--all"])) == "admin dlq purge"
    assert command_words(parse_args(["c.yaml", "shell", "dsql"])) == "shell dsql"
    assert command_words(parse_args(["c.yaml"])) == ""


# --------------------------------------------------------------------------- the status usage error


@pytest.mark.parametrize(("words", "ending"), [
    (["status", "--jsno"], "\nnext: [host] see its options:\n    dfr status --help\n"),
    (["--debug", "status", "--watch", "x"], "\nnext: [host] see its options:\n    dfr status --help\n"),
    # A second file: next: is the command with only the one given (the default screen says it).
    (["status", "other.yaml"], "\nnext: [host] give only one configuration file:\n"
                               "    dsql-fallback-replicator c.yaml status\n")])
def test_a_status_usage_error_exits_3_and_names_the_help(words: list[str], ending: str,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        main(["c.yaml", *words])
    assert caught.value.code == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    assert err.startswith("usage: ")
    assert err.endswith(ending), err


def test_other_usage_errors_still_exit_2() -> None:
    with pytest.raises(SystemExit) as caught:
        main(["c.yaml", "verify", "--jsno"])
    assert caught.value.code == ExitCode.CONFIG_ERROR


# --------------------------------------------------------------------------- explain()


def test_a_lost_connection_is_explained() -> None:
    for exc in (psycopg.OperationalError("server closed the connection unexpectedly\n\tThis probably means"),
                mysql.connector.errors.OperationalError(msg="Lost connection to MySQL server", errno=2013),
                psycopg.errors.AdminShutdown("terminating connection due to administrator command")):
        found = explain(exc)
        assert isinstance(found, TargetUnavailable), exc
        # The driver's text in why, a MySQL error's number with it; no classifier code (E16).
        assert found.what == "the connection to the target was lost"
        assert found.why == {psycopg.OperationalError: "server closed the connection unexpectedly",
                             mysql.connector.errors.OperationalError: "Lost connection to MySQL server (MySQL error "
                                                                      "2013)",
                             psycopg.errors.AdminShutdown: "terminating connection due to administrator command",
                             }[type(exc)], found.why
        assert found.action == "the target may be failing over or out of reach: run it again in a minute"
        assert [c.text for c in found.commands] == ["dfr status"] and "\n" not in (found.why or "")


@pytest.mark.parametrize("exc", [psycopg.errors.InsufficientPrivilege("permission denied for table orders"),
                                 mysql.connector.errors.ProgrammingError(msg="SELECT command denied", errno=1142),
                                 mysql.connector.errors.ProgrammingError(msg="Access denied for user", errno=1044),
                                 mysql.connector.errors.DatabaseError(msg="SUPER privilege needed", errno=1227)])
def test_a_missing_privilege_is_explained(exc: BaseException) -> None:
    found = explain(exc, account="dfr_run")
    assert found is not None and found.what.startswith("dfr_run lacks a privilege: ")
    assert found.action == "grant it; this prints the grants"
    assert [c.text for c in found.commands] == ["dfr setup sql"] and problems(found.commands) == []
    assert explain(exc).what.startswith("the replicator's account lacks a privilege: ")  # type: ignore[union-attr]


def test_a_file_error_is_explained(tmp_path: Path) -> None:
    missing = explain(FileNotFoundError(2, "No such file or directory", "/etc/dfr/x.yaml"))
    assert missing is not None and missing.what == "cannot read /etc/dfr/x.yaml: No such file or directory"
    # The owner and mode only for a permission error (E16).
    assert missing.action == "the file is not there: check the path (its owner and mode do not matter here)"
    directory = explain(IsADirectoryError(21, "Is a directory", str(tmp_path)))
    assert directory is not None and directory.what.startswith("cannot read ")
    assert directory.action == "it is a directory: check the path"
    denied = explain(PermissionError(13, "Permission denied", str(tmp_path / "new.log")))
    assert denied is not None and denied.what.startswith("cannot write ")
    assert denied.action == "the dfr wrapper runs commands as the service user: check the file's owner and mode"
    # A file without a name says nothing an operator can act on.
    assert explain(PermissionError(13, "Permission denied")) is None


def test_real_bugs_are_not_explained() -> None:
    for exc in (RuntimeError("x"), KeyError("k"), psycopg.errors.UniqueViolation("dup"),
                mysql.connector.errors.IntegrityError(msg="Duplicate entry", errno=1062)):
        assert explain(exc) is None, exc
    known = ReplicatorError("already explained")
    assert explain(known) is known


# --------------------------------------------------------------------------- the last-resort handler and status


CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


def _raising(exc: BaseException) -> Any:
    def handler(*args: Any, **kwargs: Any) -> int:
        raise exc
    return handler


def test_a_driver_error_at_the_command_line_is_not_a_bug(monkeypatch: pytest.MonkeyPatch,
                                                        capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(commands, "cmd_transactions_show",
                        _raising(psycopg.OperationalError("server closed the connection unexpectedly")))
    assert main(["prod.yaml", "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    # The 2026-12-18 skeleton: the driver's text (why:) is the full rendering's, not the screen's.
    assert err.startswith("error: the connection to the target was lost\n\n") and "why:" not in err
    assert "bug report" not in err and "internal error" not in err
    # S27: the note wraps at 76 columns, at column 0 (next: at column 0, hang 0).
    assert ("\nnext: [host] the target may be failing over or out of reach: run it again in\n"
            "a minute:\n    dfr status\n") in err                       # no lone "minute:" (V2-03)


def _trace(lines: list[str]) -> tuple[list[str], str]:
    """The lines without the ``trace:`` line(s) (a long path goes alone under its label), and the
    path."""
    at = next(i for i, line in enumerate(lines) if line.startswith("  trace:"))
    if lines[at] == "  trace:":
        return lines[:at] + lines[at + 2:], lines[at + 1].strip()
    return lines[:at] + lines[at + 1:], lines[at].removeprefix("  trace: ")


def test_only_a_real_bug_asks_for_the_bug_report_with_its_line(monkeypatch: pytest.MonkeyPatch,
                                                              capsys: pytest.CaptureFixture[str],
                                                              crash_directory: Path) -> None:
    monkeypatch.setattr(commands, "cmd_transactions_show", _raising(RuntimeError("password=hunter2 broke")))
    assert main([CONFIG, "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    # E15: a bug in dfr, the exception's type, its crash file (rank 3 of the 2026-12-09 CLI
    # benchmark, STYLE rule 32), and where the report goes, with what: never "run it again".
    assert err.startswith("error: unexpected internal error: a bug in dfr\n")
    # The exception's type and where it was raised are the full rendering's (why:, the 2026-12-18
    # skeleton) and the crash file's; the screen has line 1, the trace row and next:.
    assert "why:" not in err and "hunter2" not in err
    assert "       at tests/" not in err
    lines, path = _trace(err.splitlines())
    # The file is under the logs directory, named by the time and the command, 0640, masked.
    found = Path(path)
    assert found.parent == crash_directory and re.fullmatch(r"\d{8}-\d{4}-admin-transactions\.txt", found.name)
    assert found.stat().st_mode & 0o777 == 0o640
    text = found.read_text()
    assert text.startswith("dfr crash report\n") and "RuntimeError: password=*** broke" in text
    assert "hunter2" not in text and "Traceback (most recent call last):" in text
    # The handler here is the test's: the tool's last line is where main called it.
    assert re.search(r"\n       at cli/main\.py:\d+ in main\n", text) or "cli/main.py" in text
    # A read-only command: the bug report's step alone, as next:, after one blank line (R-D).
    assert lines[1:] == ["",
                         "next: [host] attach the trace file and what this prints to a GitHub issue:",
                         "    dfr --version --verbose"]
    assert "Traceback" not in err and "--debug" not in err
    # Another configuration than the service's: the same step (dfr --version --verbose names the build and its parts).
    monkeypatch.setattr(commands, "cmd_transactions_show", _raising(RuntimeError("broke")))
    assert main(["prod.yaml", "admin", "transactions", "--json"]) == ExitCode.RUNTIME_ERROR
    out, err = capsys.readouterr()
    assert err.endswith("\nnext: [host] attach the trace file and what this prints to a GitHub issue:\n"
                        "    dfr --version --verbose\n"), err
    document = json.loads(out)["error"]
    # The JSON names the file in the optional error.detail (E1): no new key.
    assert document["detail"].startswith(f"trace: {crash_directory}/") and document["kind"] == "internal"
    assert [c["text"] for c in document["commands"]] == ["dfr --version --verbose"]


@pytest.mark.parametrize(("argv", "handler", "stands", "code"), [
    ([CONFIG, "rollback", "--apply", "--reason", "test", "--yes"], "cmd_rollback", "dfr rollback --dry-run",
     ExitCode.RUNTIME_ERROR),
    # The dry run's bug is 3 (other18, STYLE rule 41): its 1 is a check that fails.
    ([CONFIG, "rollback", "--dry-run"], "cmd_rollback", "dfr", ExitCode.SENTINEL),
    ([CONFIG, "admin", "dlq", "purge", "--all", "--yes"], "cmd_dlq_purge", "dfr", ExitCode.RUNTIME_ERROR),
    (["prod.yaml", "rollback", "--apply", "--reason", "test", "--yes"], "cmd_rollback",
     "sudo -u dfr DFR_STATE_DIR=/var/lib/dsql-fallback-replicator DFR_ENV_FILE=/etc/dsql-fallback-replicator/env "
     "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator prod.yaml rollback --dry-run",
     ExitCode.RUNTIME_ERROR),
])
def test_a_bug_in_a_write_command_never_asks_to_run_it_again(
        argv: list[str], handler: str, stands: str, code: int, monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str], crash_directory: Path) -> None:
    """D15 of batch B: the error told ``rollback --apply --yes`` (and ``teardown --yes``) to be run
    again with --debug. Now: not again, where it stands first (the rollback's dry run, else dfr),
    then the file and dfr --version --verbose."""
    monkeypatch.setattr(commands, handler, _raising(KeyError("shard_id")))
    assert main(argv) == code
    err = capsys.readouterr().err
    lines, path = _trace(err.splitlines())
    # The exception (why:) is the full rendering's and the crash file's (the 2026-12-18 skeleton).
    assert lines[:2] == ["error: unexpected internal error: a bug in dfr", ""] and "why:" not in err
    assert Path(path).parent == crash_directory and Path(path).is_file()
    assert "KeyError: 'shard_id'" in Path(path).read_text()
    steps = [line for line in lines[2:] if not is_copy_marker(line)]
    joined = " ".join(" ".join(steps).replace(" \\ ", " ").split())
    assert joined == (f"next: [host] do not run it again to get the trace; see where it stands first: {stands} "
                      "then: [host] attach the trace file and what this prints to a GitHub issue: "
                      "dfr --version --verbose"), joined
    # then: right under next:'s block (R-D: no blank line).
    assert "" not in lines[2:] and steps[-2:] == [
        "then: [host] attach the trace file and what this prints to a GitHub issue:", "    dfr --version --verbose"]
    assert "--debug" not in err and "again with" not in err


@pytest.mark.parametrize(("words", "handler", "terminal", "code"), [
    (["verify"], "cmd_verify", False, ExitCode.SENTINEL),
    (["verify", "--tables", "orders", "--pk", "7"], "cmd_verify", False, ExitCode.SENTINEL),
    (["verify", "--json"], "cmd_verify", False, ExitCode.SENTINEL),
    (["rollback", "--dry-run", "--json"], "cmd_rollback", True, ExitCode.SENTINEL),
    # A rollback alone runs the dry run without a terminal and with --json (cutback_cmd's rule).
    (["rollback"], "cmd_rollback", False, ExitCode.SENTINEL),
    (["rollback", "--json"], "cmd_rollback", True, ExitCode.SENTINEL),
    ([], "cmd_next", False, ExitCode.SENTINEL),
    (["status"], "cmd_status", False, ExitCode.SENTINEL),
    # In a terminal a rollback alone asks, and a bug after the questions may have frozen: 1.
    (["rollback"], "cmd_rollback", True, ExitCode.RUNTIME_ERROR),
    # dfr start reads 3 from these as "cannot tell", which goes on after the first start: 1.
    (["check"], "cmd_check", False, ExitCode.RUNTIME_ERROR),
    (["check", "--json", "--for-start", "--again", "start"], "cmd_check", False, ExitCode.RUNTIME_ERROR),
    (["run", "--check", "--json"], "cmd_run", False, ExitCode.RUNTIME_ERROR),
    (["run", "--dry-run", "--json"], "cmd_run", False, ExitCode.RUNTIME_ERROR),
    (["init", "--yes", "--json"], "cmd_init", False, ExitCode.RUNTIME_ERROR),
    (["admin", "transactions"], "cmd_transactions_show", False, ExitCode.RUNTIME_ERROR),
])
def test_a_bug_exits_3_where_1_is_an_answer(words: list[str], handler: str, terminal: bool, code: int,
                                            monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
                                            crash_directory: Path) -> None:
    """other18 of the 2026-12-09 CLI benchmark (D41, STYLE rule 41): verify's 1 is a difference
    and the dry run's a check that fails, so a script read a bug as the answer. Their bug is 3,
    with its crash file and the same steps; check, run --check and init keep 1 for dfr start."""
    from dsql_fallback_replicator.cli import prompt

    monkeypatch.setattr(prompt, "interactive", lambda *a, **k: terminal)
    monkeypatch.setattr(commands, handler, _raising(KeyError("shard_id")))
    assert main([CONFIG, *words]) == code
    out, err = capsys.readouterr()
    lines, path = _trace(err.splitlines())
    assert lines[0] == "error: unexpected internal error: a bug in dfr"
    assert Path(path).parent == crash_directory and Path(path).is_file()
    if "--json" in words:
        document = json.loads(out)
        assert document["error"]["kind"] == "internal" and document["exit_code"] == code


def test_an_internal_error_raised_as_its_own_exits_3_in_verify(monkeypatch: pytest.MonkeyPatch,
                                                               capsys: pytest.CaptureFixture[str],
                                                               crash_directory: Path) -> None:
    """A bug raised as a ReplicatorError of kind internal (a read-only command that reached a
    write) takes the same exit as an exception: 3 in verify, its own 1 elsewhere."""
    bug = ReplicatorError("unexpected internal error: a bug in dfr", why="it reached a write", kind="internal")
    monkeypatch.setattr(commands, "cmd_verify", _raising(bug))
    assert main([CONFIG, "verify"]) == ExitCode.SENTINEL
    capsys.readouterr()
    again = ReplicatorError("unexpected internal error: a bug in dfr", why="it reached a write", kind="internal")
    monkeypatch.setattr(commands, "cmd_transactions_show", _raising(again))
    assert main([CONFIG, "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    capsys.readouterr()
    # Not a bug: verify's error of its own keeps its exit.
    monkeypatch.setattr(commands, "cmd_verify", _raising(TargetUnavailable("DSQL is not reachable")))
    assert main([CONFIG, "verify"]) == TargetUnavailable("x").exit_code
    assert "a bug in dfr" not in capsys.readouterr().err


def test_the_trace_line_wraps_a_long_path_alone_and_a_short_one_stays() -> None:
    from dsql_fallback_replicator.cli.output import format_error

    err = ReplicatorError("unexpected internal error: a bug in dfr", why="KeyError: 'x'", kind="internal")
    err.trace = "/var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt"
    # The trace row right under line 1 (the why is the full rendering's: 2026-12-18 skeleton).
    assert format_error(err).splitlines()[1] == f"  trace: {err.trace}"
    assert format_error(err, verbose=True).splitlines()[1:3] == ["  why: KeyError: 'x'", f"  trace: {err.trace}"]
    err.trace = "/var/log/dsql-fallback-replicator/crash/20261209-0412-admin-resync.txt"
    assert format_error(err).splitlines()[1:3] == ["  trace:", f"    {err.trace}"]
    err.trace, err.trace_text = "not written (no /var/log/dsql-fallback-replicator here)", "dfr crash report\n"
    shown = format_error(err).splitlines()
    assert shown[1:3] == ["  trace: not written (no /var/log/dsql-fallback-replicator here); it",
                          "         follows below"]
    assert all(len(line) <= 76 or len(line.split()) == 1 for line in shown)
    # The label dim with color (as detail:), the path plain.
    err.trace, err.trace_text = "/var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt", None
    assert format_error(err, color=True).splitlines()[1] == f"  \x1b[2mtrace:\x1b[0m {err.trace}"


def test_a_not_yet_then_note_without_commands_prints_no_then_line() -> None:
    """host_state.NotYet's ``then_note`` pairs with its ``then`` (the screens'), not with
    ``then_commands``: the error form prints a ``then:`` step only with its commands, as
    ``error_json`` reads it. A NoClone after the tools-only block (``with_tools``) and one before
    the preparation with a block printed the next: note again under ``then:``."""
    from dsql_fallback_replicator import host_state
    from dsql_fallback_replicator.cli.output import format_error
    from dsql_fallback_replicator.cli.report import error_json
    from dsql_fallback_replicator.runnable import dfr

    base = host_state.NoClone("not yet: no clone yet", action="make the clone in the admin shell",
                              commands=(dfr("status"),))
    told = host_state.with_tools(base, note="make the clone in the admin shell", block=("./dfr-fetch",))
    # One block under the step's own label (G02-no-clone-old-tools): no then: at all.
    assert told.then_note is None and told.then == () and told.then_commands == ()
    shown = format_error(told).splitlines()
    assert not any(line.lstrip().startswith("then:") for line in shown), shown
    assert sum("make the clone in the admin shell" in line for line in shown) == 1
    missing = host_state.preparation_missing(base, code="aws_missing", missing="no stack", item="x", why="y",
                                             note="run it", block=("./dfr-run prepare",),
                                             then_note="then make the clone", then=(dfr("status"),))
    assert not any(line.lstrip().startswith("then:") for line in format_error(missing).splitlines())
    assert error_json(missing, command="status", config="c.yaml")["error"]["note"] == "then make the clone"
    # A bug's then: (then_commands) stays.
    bug = ReplicatorError("unexpected internal error: a bug in dfr", action="do not run it again",
                          commands=(dfr("status"),), then_note="attach the trace file", then_commands=(dfr("--version"),))
    assert "then: [host] attach the trace file:" in format_error(bug).splitlines()


def test_a_crash_file_that_cannot_be_written_follows_the_block(monkeypatch: pytest.MonkeyPatch,
                                                               capsys: pytest.CaptureFixture[str],
                                                               tmp_path: Path) -> None:
    """A workstation, a host without the logs directory: the report on standard error instead,
    masked, once (with --debug too), and the note asks for it."""
    from dsql_fallback_replicator import crash

    monkeypatch.setattr(crash, "DIRECTORY", tmp_path / "none" / "crash")
    monkeypatch.setattr(commands, "cmd_rollback", _raising(RuntimeError("password=hunter2 broke")))
    assert main([CONFIG, "rollback", "--apply", "--reason", "test", "--yes", "--debug"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    flat = " ".join(err.split())
    assert f"trace: not written (no {tmp_path / 'none'} here); it follows below" in flat
    assert "then: [host] attach the report below and what this prints to a GitHub issue: dfr --version --verbose" \
        in flat
    block, _, below = err.partition("    dfr --version --verbose\n\n")
    assert below.startswith("dfr crash report\n") and below.count("Traceback (most recent call last):") == 1
    assert "hunter2" not in err and "RuntimeError: password=*** broke" in below
    assert not (tmp_path / "none").exists()


def test_a_bug_names_its_crash_file_in_the_activity_line(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                        capsys: pytest.CaptureFixture[str],
                                                        crash_directory: Path) -> None:
    from dsql_fallback_replicator import activity

    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(path=str(log)))
    monkeypatch.setattr(commands, "cmd_transactions_show", _raising(RuntimeError("broke")))
    assert main([CONFIG, "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    capsys.readouterr()
    # The line, then the screen it kept (every command but the views keeps its full rendering:
    # decision 1 of the 2026-12-18 redesign), the why included.
    line, *kept = log.read_text().splitlines()
    assert f" · trace: {crash_directory}/" in line and line.endswith(
        "admin-transactions.txt · error: unexpected internal error: a bug in dfr"), line
    assert kept and all(row.startswith(activity.OUTPUT_PREFIX) for row in kept)
    assert any("why: RuntimeError: broke" in row for row in kept), kept


def test_a_read_only_command_that_reached_a_write_leaves_a_crash_file(monkeypatch: pytest.MonkeyPatch,
                                                                     capsys: pytest.CaptureFixture[str],
                                                                     crash_directory: Path) -> None:
    """readonly.WriteRefused is a bug raised as an error of its own: its file and the same step,
    no "(--debug shows where)"."""
    from dsql_fallback_replicator import readonly

    monkeypatch.setattr(commands, "cmd_transactions_show", _raising(readonly.WriteRefused("admin transactions",
                                                                                         "AWS sqs SendMessage")))
    assert main([CONFIG, "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    lines, path = _trace(err.splitlines())
    assert " ".join(" ".join(lines[:2]).split()) == (
        "error: dfr admin transactions is read-only and reached a write (AWS sqs SendMessage): nothing was changed")
    assert Path(path).parent == crash_directory and "WriteRefused" in Path(path).read_text()
    assert lines[-2:] == ["next: [host] attach the trace file and what this prints to a GitHub issue:",
                          "    dfr --version --verbose"]
    assert "--debug" not in err


def test_no_internal_error_asks_for_debug() -> None:
    """The --debug rerun note is gone (D15): from the bug's notes and from the handler."""
    from dsql_fallback_replicator import crash, readonly
    from dsql_fallback_replicator.cli import main as main_module, run_cmd

    for text in (crash.NOT_AGAIN, crash.ATTACH, crash.ATTACH_BELOW, crash.ATTACH_NONE, crash.CHILD_NOTE,
                 run_cmd.UNEXPECTED_ACTION, readonly.WriteRefused("status", "x").action or ""):
        assert "--debug" not in text and "again with" not in text, text
    assert not hasattr(main_module, "bug_rerun")


def test_the_bug_reports_line_is_the_tools_own_not_a_librarys() -> None:
    """A bug raised deep in a library names the tool's line that called it."""
    from dsql_fallback_replicator.cli.main import internal_error

    source = "def broken(text):\n    import json\n    return json.loads(text)\n"
    space: dict[str, Any] = {}
    exec(compile(source, "/opt/x/site-packages/dsql_fallback_replicator/cli/fake.py", "exec"), space)
    with pytest.raises(ValueError) as caught:
        space["broken"]("{")
    found = internal_error(caught.value, "unexpected internal error: a bug in dfr", write=False)
    assert found.why is not None and found.why.splitlines()[-1] == "at cli/fake.py:3 in broken"
    assert found.why.startswith("JSONDecodeError: ")
    assert found.kind == "internal" and "GitHub issue" in (found.action or "") and found.trace


def test_a_watched_status_writes_its_error_as_one_line(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                       capsys: pytest.CaptureFixture[str]) -> None:
    """status --watch --json is one document per line: the error that ends it is one line too."""
    assert main([str(tmp_path / "missing.yaml"), "status", "--watch", "--json"]) == StatusExitCode.UNAVAILABLE
    out = capsys.readouterr().out
    assert out.count("\n") == 1 and json.loads(out)["ok"] is False


@pytest.mark.parametrize(("kind", "says", "bug"), [
    ("file", "error: cannot read {unreadable}: Permission denied", False),
    # The driver's text and the exception (why:) are the full rendering's (the 2026-12-18 skeleton).
    ("driver", "error: the connection to the target was lost next: [host] the target may be failing over", False),
    ("bug", "error: status could not be determined: a bug in dfr trace: ", True),
])
def test_status_explains_driver_and_file_errors_and_exits_3(kind: str, says: str, bug: bool,
                                                            monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                            minimal: dict[str, Any],
                                                            capsys: pytest.CaptureFixture[str]) -> None:
    import os

    import yaml

    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(minimal))
    path.chmod(0o600)
    unreadable = tmp_path / "status.json"
    unreadable.write_text("{}")
    unreadable.chmod(0)
    if kind == "file" and os.access(unreadable, os.R_OK):
        pytest.skip("root reads any file")
    exc = {"file": PermissionError(13, "Permission denied", str(unreadable)),
           "driver": psycopg.OperationalError("connection to server at db failed: timeout expired"),
           "bug": RuntimeError("boom")}[kind]
    says = says.format(unreadable=unreadable)
    monkeypatch.setattr(status_cmd, "run_status", _raising(exc))
    assert main([str(path), "status"]) == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    # S27: the error wraps at 76 columns (a long path stands alone on its line).
    assert " ".join(err.split()).startswith(says), err
    assert all(len(line) <= 76 or len(line.split()) == 1 for line in err.splitlines()), err
    assert ("GitHub issue" in " ".join(err.split())) is bug


def test_the_error_block_goes_to_the_journal_with_priority_err(monkeypatch: pytest.MonkeyPatch,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(logs, "to_journal", lambda stream, environ=None: True)
    monkeypatch.setattr(commands, "cmd_transactions_show",
                        _raising(ReplicatorError("it broke", why="first\nsecond", action="look")))
    assert main(["prod.yaml", "admin", "transactions"]) == ExitCode.RUNTIME_ERROR
    err = capsys.readouterr().err
    # The journal is a log: the full rendering (the why too), next: at column 0, no blank line.
    assert err.splitlines() == ["<3>error: it broke", "<3>  why: first", "<3>       second", "<3>next: look"]


# --------------------------------------------------------------------------- sudo refused (D28)


@pytest.mark.parametrize(("words", "code"), [
    (["status"], StatusExitCode.UNAVAILABLE), (["check"], 3), ([], 3), (["verify"], ExitCode.CONFIG_ERROR),
    (["start"], ExitCode.CONFIG_ERROR), (["logs"], ExitCode.CONFIG_ERROR)])
@pytest.mark.parametrize("whom", ["dfr", "root"])
def test_a_sudo_that_refused_is_said_so_before_the_command_runs(words: list[str], code: int, whom: str,
                                                                monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    """The wrapper's DFR_SUDO_REFUSED (batch D, D28, other14): the program runs as the person and
    says that sudo would not run it, instead of a DEGRADED or a file it cannot read; exit 3 where
    3 is "cannot tell" (status, check, dfr alone), else 2. Nothing runs: no handler, no
    configuration read (the file does not exist), and no activity line."""
    from dsql_fallback_replicator import activity

    log = tmp_path / "activity.log"
    monkeypatch.setattr(activity, "current", activity.Settings(path=str(log)))
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    monkeypatch.setenv("DFR_SUDO_REFUSED", whom)
    monkeypatch.setattr("getpass.getuser", lambda: "ssm-user")
    for name in ("cmd_status", "cmd_check", "cmd_next", "cmd_verify", "cmd_start", "cmd_logs"):
        if hasattr(commands, name):
            monkeypatch.setattr(commands, name, _raising(AssertionError(f"{name} ran")))
    assert main([str(tmp_path / "missing.yaml"), *words]) == code
    out, err = capsys.readouterr()
    as_whom = "root" if whom == "root" else "dfr, the service user"
    # A refusal before anything ran: line 1 says refused: (the 2026-12-18 skeleton); its why is the
    # full rendering's.
    assert out == "" and " ".join(err.split()).startswith(
        f"refused: sudo does not let ssm-user run commands as {as_whom} next: [host] run it from an account "
        "with full sudo (SETENV), such as ssm-user in Session Manager; what such an account needs: dfr help "
        "\"Access and sudo\""), err
    assert "why:" not in err
    assert not log.exists()


@pytest.mark.parametrize(("words", "code"), [(["status", "--json"], 3), (["check", "--json"], 3),
                                             (["--json"], 3), (["verify", "--json"], 2)])
def test_a_sudo_that_refused_is_a_json_error_with_its_code(words: list[str], code: int,
                                                           monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                           capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    monkeypatch.setenv("DFR_SUDO_REFUSED", "dfr")
    assert main([str(tmp_path / "missing.yaml"), *words]) == code
    document = json.loads(capsys.readouterr().out)
    assert document["ok"] is False and document["exit_code"] == code
    assert document["error"]["code"] == "sudo_refused" and document["error"]["kind"] == "refused"


def test_without_the_wrapper_s_word_sudo_is_never_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                         capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.delenv("DFR_SUDO_REFUSED", raising=False)
    assert main([str(tmp_path / "missing.yaml"), "verify"]) == ExitCode.CONFIG_ERROR
    assert "sudo" not in capsys.readouterr().err


# --------------------------------------------------------------------------- the record keeps the why (G08)


def test_a_not_started_refusal_keeps_its_why_in_the_record_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                capsys: pytest.CaptureFixture[str]) -> None:
    """G08-verify-not-started: the screen drops ``_dfr_meta does not exist on the target``;
    --verbose and the record keep it (the 2026-12-18 redesign, decision 1). main() asked
    not_started for the why with --verbose only, so the record had the screen's lines alone."""
    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.meta import schema

    from .test_not_yet import MISSING, _cloned, _raising_after_the_load

    _, path = _cloned(tmp_path, monkeypatch)
    written: list[str] = []
    monkeypatch.setattr(activity, "write", lambda text, **kwargs: written.append(text) or True)
    monkeypatch.setattr(activity, "current", activity.Settings(path="/nowhere/activity.log"))
    monkeypatch.setattr(commands, "cmd_verify", _raising_after_the_load(path, schema.StateStoreVersionError(MISSING)))
    code = main([str(path), "verify"])
    err = capsys.readouterr().err
    assert code == int(schema.StateStoreVersionError(MISSING).exit_code)
    assert err.startswith("not yet: ") and MISSING not in err and "details:" not in err, err
    [record] = written
    kept = [line.removeprefix(activity.OUTPUT_PREFIX) for line in record.splitlines()[1:]]
    assert f"  why: {MISSING}" in kept, record
    assert kept[0] == err.splitlines()[0] and "next: [host] start replication:" in kept, record
    # --json says it as before (it asked for the why already).
    monkeypatch.setattr(activity, "current", activity.Settings(path=None))
    main([str(path), "verify", "--json"])
    assert json.loads(capsys.readouterr().out)["error"]["why"] == MISSING
