# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The call trace (other5 of the 2026-12-09 CLI benchmark, batch D's D21; STYLE rule 40): a line
per AWS or database call under --debug or DFR_DEBUG=1, never a parameter, a body or a user name;
under run the failures only, as journal records."""

from __future__ import annotations

import ast
import io
import json
import logging
import socket
from pathlib import Path
from typing import Any

import boto3
import pytest
from botocore.stub import Stubber

from dsql_fallback_replicator import activity, calltrace
from dsql_fallback_replicator.logs import configure_logging

SRC = Path(__file__).resolve().parents[2] / "src" / "dsql_fallback_replicator"
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run-AbCdEf"


@pytest.fixture
def addresses(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """getaddrinfo answered from a table: no DNS in a test."""
    table = {"secretsmanager.ap-northeast-2.amazonaws.com": "52.95.1.10",
             "kinesis.ap-northeast-2.amazonaws.com": "10.0.12.34",
             "db.example": "10.0.3.21"}

    def fake(host: str, port: Any, *args: Any, **kwargs: Any) -> list[Any]:
        if host not in table:
            raise socket.gaierror(-2, "Name or service not known")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (table[host], 0))]

    monkeypatch.setattr(socket, "getaddrinfo", fake)
    return table


class _Err:
    """What the test wrote to standard error so far (pytest's capture: a fixture's own sys.stderr
    would be put back by it between setup and the call)."""

    def __init__(self, capsys: pytest.CaptureFixture[str]) -> None:
        self.capsys = capsys
        self.seen = ""

    def getvalue(self) -> str:
        self.seen += self.capsys.readouterr().err
        return self.seen


@pytest.fixture
def err(capsys: pytest.CaptureFixture[str]) -> _Err:
    return _Err(capsys)


def _secrets(stubbed: bool = True) -> tuple[Any, Stubber]:
    client = boto3.session.Session(region_name="ap-northeast-2", aws_access_key_id="AKIAEXAMPLE",
                                   aws_secret_access_key="example").client("secretsmanager")
    return calltrace.attach(client), Stubber(client)


def test_off_by_default_nothing_is_attached_or_written(err: _Err, addresses: dict[str, str]) -> None:
    client, stub = _secrets()
    stub.add_response("get_secret_value", {"SecretString": "hunter2"}, {"SecretId": SECRET})
    with stub:
        client.get_secret_value(SecretId=SECRET)
    with calltrace.connect("postgresql", "db.example", 5432):
        pass
    assert err.getvalue() == ""


def test_one_line_per_call_with_no_parameter_or_value(err: _Err, addresses: dict[str, str]) -> None:
    calltrace.enable(True)
    client, stub = _secrets()
    stub.add_response("get_secret_value", {"SecretString": '{"username": "dfr_run", "password": "hunter2"}'},
                      {"SecretId": SECRET})
    stub.add_client_error("get_secret_value", "AccessDeniedException", "User: arn:aws:sts::1:assumed-role/x is "
                          "not authorized", http_status_code=400, expected_params={"SecretId": SECRET})
    with stub:
        client.get_secret_value(SecretId=SECRET)
        with pytest.raises(Exception):
            client.get_secret_value(SecretId=SECRET)
    lines = err.getvalue().splitlines()
    assert lines[0] == calltrace.WARNING
    assert len(lines) == 3, lines
    assert lines[1].startswith("debug: secretsmanager GetSecretValue · secretsmanager.ap-northeast-2.amazonaws.com "
                               "52.95.1.10 (public) · attempt 1 · 200 · "), lines[1]
    assert " · AccessDeniedException · " in lines[2] and lines[2].endswith(" ms"), lines[2]
    text = err.getvalue()
    for secret in ("hunter2", "dfr_run", "dfr-run-AbCdEf", SECRET, "assumed-role", "not authorized"):
        assert secret not in text, secret


def test_the_warning_comes_once_per_process(err: _Err, addresses: dict[str, str]) -> None:
    calltrace.enable(True)
    for _ in range(3):
        with calltrace.connect("mysql", "db.example", 3306):
            pass
    lines = err.getvalue().splitlines()
    assert lines.count(calltrace.WARNING) == 1 and len(lines) == 4
    assert lines[1].startswith("debug: connect mysql · db.example:3306 10.0.3.21 (private) · attempt 1 · connected · ")


def test_dfr_debug_1_turns_it_on_and_another_value_does_not(err: _Err, addresses: dict[str, str],
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(calltrace.DEBUG_ENV, "0")
    assert not calltrace.enabled()
    monkeypatch.setenv(calltrace.DEBUG_ENV, "1")
    assert calltrace.enabled()


def test_private_public_and_unresolved(err: _Err, addresses: dict[str, str]) -> None:
    calltrace.enable(True)
    with calltrace.connect("dsql", "db.example", 5432):
        pass
    with pytest.raises(OSError):
        with calltrace.attempt(2), calltrace.connect("postgresql", "nowhere.example", 5432):
            raise OSError('could not translate host name "nowhere.example" for user dfr_run')
    lines = err.getvalue().splitlines()
    assert "db.example:5432 10.0.3.21 (private) · attempt 1 · connected" in lines[1]
    assert "nowhere.example:5432 unresolved · attempt 2 · failed: does not resolve · " in lines[2], lines[2]
    assert "dfr_run" not in err.getvalue()


@pytest.mark.parametrize(("message", "kind"), [
    ("connection to server at \"h\" (10.0.0.1), port 5432 failed: timeout expired", "timed out"),
    ("connection refused", "refused"),
    ('password authentication failed for user "dfr_run"', "login refused"),
    ("1045 (28000): Access denied for user 'dfr_run'@'10.0.0.5'", "login refused"),
    ("SSL error: certificate verify failed", "TLS"),
    ("something else entirely", "OSError"),
])
def test_a_failure_is_said_in_a_word_never_its_message(message: str, kind: str) -> None:
    assert calltrace.failure_kind(OSError(message)) == kind


def test_the_lines_skip_the_activity_log_s_copy(err: _Err, addresses: dict[str, str]) -> None:
    calltrace.enable(True)
    kept: list[str] = []
    import sys

    tee = activity.Tee(sys.stderr, kept)
    saved, sys.stderr = sys.stderr, tee  # type: ignore[assignment]
    try:
        with calltrace.connect("mysql", "db.example", 3306):
            pass
    finally:
        sys.stderr = saved
    assert "db.example" in err.getvalue() and kept == []


def test_run_writes_failures_only_as_journal_records(err: _Err, addresses: dict[str, str]) -> None:
    calltrace.enable(True)
    out = io.StringIO()
    configure_logging("INFO", out, journal=False)
    try:
        calltrace.failures_only()
        client, stub = _secrets()
        stub.add_response("get_secret_value", {"SecretString": "hunter2"}, {"SecretId": SECRET})
        stub.add_client_error("get_secret_value", "ThrottlingException", "slow down", http_status_code=400,
                              expected_params={"SecretId": SECRET})
        with stub:
            client.get_secret_value(SecretId=SECRET)
            with pytest.raises(Exception):
                client.get_secret_value(SecretId=SECRET)
    finally:
        logging.getLogger("dsql_fallback_replicator").handlers.clear()
    assert err.getvalue() == ""                     # nothing on standard error under run
    records = [json.loads(line) for line in out.getvalue().splitlines()]
    assert [r["msg"] for r in records] == [calltrace.WARNING[len(calltrace.PREFIX):], calltrace.FAILED]
    failed = records[1]
    assert failed["level"] == "WARNING"
    assert {k: failed[k] for k in ("service", "operation", "host", "address", "scope", "attempt", "status")} == {
        "service": "secretsmanager", "operation": "GetSecretValue",
        "host": "secretsmanager.ap-northeast-2.amazonaws.com", "address": "52.95.1.10", "scope": "public",
        "attempt": 1, "status": "ThrottlingException"}
    assert isinstance(failed["ms"], int)
    assert "hunter2" not in out.getvalue()


# --------------------------------------------------------------------------- every site goes through it

_DRIVERS = {("psycopg", "connect"), ("connector", "connect"), ("aurora_dsql_psycopg", "connect")}


def _parents(tree: ast.AST) -> dict[ast.AST, ast.AST]:
    return {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}


def _is(node: ast.AST, name: str) -> bool:
    return isinstance(node, ast.Attribute) and node.attr == name and isinstance(node.value, ast.Name) \
        and node.value.id == "calltrace"


def _inside_connect(node: ast.AST, parents: dict[ast.AST, ast.AST]) -> bool:
    while node in parents:
        node = parents[node]
        if isinstance(node, ast.With) and any(isinstance(item.context_expr, ast.Call)
                                              and _is(item.context_expr.func, "connect") for item in node.items):
            return True
    return False


def test_every_client_and_database_connect_is_traced() -> None:
    """Each ``.client(`` the program makes is ``calltrace.attach(...)``'s argument, and each driver's
    connect (psycopg, mysql.connector, aurora_dsql_psycopg) is inside ``with calltrace.connect``."""
    clients = connects = 0
    for path in sorted(SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        parents = _parents(tree)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            where = f"{path.relative_to(SRC)}:{node.lineno}"
            if node.func.attr == "client":
                parent = parents.get(node)
                assert isinstance(parent, ast.Call) and _is(parent.func, "attach"), where
                clients += 1
            owner = node.func.value
            name = owner.attr if isinstance(owner, ast.Attribute) else getattr(owner, "id", None)
            if (name, node.func.attr) in _DRIVERS:
                assert _inside_connect(node, parents), where
                connects += 1
    assert clients >= 6 and connects == 3, (clients, connects)


# --------------------------------------------------------------------------- the screen's in-place lines (D-UX-2)


@pytest.fixture
def pty_stream() -> Any:
    """A real terminal's stream (a pty), as the live lines and the watch's redraw ask for one."""
    import os

    leader, follower = os.openpty()
    stream = os.fdopen(follower, "w", encoding="utf-8")
    try:
        yield stream
    finally:
        stream.close()
        os.close(leader)


def test_on_screen_is_the_trace_this_command_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(calltrace.DEBUG_ENV, raising=False)
    monkeypatch.delenv(calltrace.FAILURES_ENV, raising=False)
    assert not calltrace.on_screen()
    calltrace.enable(True)
    assert calltrace.on_screen()
    calltrace.failures_only()               # run's: journal records, nothing on the screen
    assert not calltrace.on_screen()


def test_a_trace_line_never_lands_on_a_live_line(err: _Err, addresses: dict[str, str], pty_stream: Any,
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    """The review of batch D, D-UX-2: a live line is ``\\r\\033[K  ◌ …`` with no newline, repainted
    each second, and a trace line written meanwhile was glued to it, then wiped. Under the trace
    there is no live line: each trace line starts at column 0, the progress lines are lines."""
    from dsql_fallback_replicator.cli import live, live_line

    monkeypatch.delenv("TERM", raising=False)

    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    assert live_line.terminal(Terminal()) and live.terminal(pty_stream)
    assert isinstance(live.progress_stream(pty_stream), live.Live)
    calltrace.enable(True)
    assert not live_line.terminal(Terminal()) and not live.terminal(pty_stream)
    assert live.progress_stream(pty_stream) is pty_stream
    screen = Terminal()
    with live_line.LiveLine(screen, "reading the target"):
        client, stub = _secrets()
        stub.add_response("get_secret_value", {"Name": "dfr-run", "SecretString": "x"}, {"SecretId": SECRET})
        with stub:
            client.get_secret_value(SecretId=SECRET)
    assert screen.getvalue() == ""
    lines = err.getvalue().split("\n")
    assert lines[0] == calltrace.WARNING and lines[1].startswith(calltrace.PREFIX), lines
    assert "\r" not in err.getvalue() and "\x1b" not in err.getvalue()


def test_status_watch_appends_its_frames_under_the_trace(monkeypatch: pytest.MonkeyPatch, pty_stream: Any) -> None:
    """--watch redrew each frame in place (ESC[H … ESC[J), wiping the trace lines printed during the
    refresh, and its slow-refresh footer rewrote the line above it: under the trace each frame
    comes after the last, with no footer (SlowFooter is on only with clear_screen)."""
    import sys

    from dsql_fallback_replicator import services
    from dsql_fallback_replicator.cli import commands, status_cmd
    from dsql_fallback_replicator.cli.main import parse_args

    from .setup_harness import clone_config

    seen: dict[str, Any] = {}
    monkeypatch.delenv("TERM", raising=False)
    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setattr(services, "default_services", lambda cfg: None)
    monkeypatch.setattr(status_cmd, "run_status", lambda cfg, svc, **kw: seen.update(kw) or 0)
    monkeypatch.setattr(sys, "stdout", pty_stream)
    args = parse_args(["/etc/dsql-fallback-replicator/config.yaml", "status", "--watch", "2"])
    commands.cmd_status(args)
    assert (seen["clear_screen"], seen["appended"]) == (True, False)
    calltrace.enable(True)
    commands.cmd_status(args)
    assert (seen["clear_screen"], seen["appended"]) == (False, True)
