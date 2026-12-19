# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr configure installs the configuration itself (S16, §6): after the last answer it writes the
file and asks nothing more (decision 2 of the 2026-12-18 redesign: the file changes nothing in AWS),
and never writes over one; with one installed, the changed answers go into
<stem>.d/90-local.yaml and config.yaml stays as it is. What the removed preview showed (every
value, the owner, the password's line) is the activity record's."""

from __future__ import annotations

import copy
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import activity, envfile, host_state
from dsql_fallback_replicator.cli import config_cmd, configure_cmd, next_cmd
from dsql_fallback_replicator.cli.output import copy_marker, format_error
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.envfile import parse
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host_state import alone
from dsql_fallback_replicator.runnable import BINARY, HOST_CONFIG, Command, admin_shell_setup, dfr

from .conftest import _MINIMAL
from .runnable_checks import problems, rendered_problems

# Bare dfr's own reads for configure (the autouse fixture stubs them; the real-decider tests put it back).
REAL_HOST_ANSWER = configure_cmd.host_answer
ETC = "/etc/dsql-fallback-replicator"
CLUSTER = "exampleclusterid0123456789"
ORIGINAL = "app.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
CLONE = "app-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-1a2b-AbC123"
PASSWORD = "s3cr$t pw"
TOPIC = "arn:aws:sns:ap-northeast-2:111122223333:dfr-alerts"
PLACE = ("ap-northeast-2", "111122223333")
INSTANCE = "i-0123456789abcdef0"
# engine, region, account, cluster, stream, the choice (1), original, clone, database, password source,
# user, variable, schemas, SNS topic: a PostgreSQL target whose password is in the env file.
POSTGRES_ENV = f"aurora-postgresql\n\n\n{CLUSTER}\n\n\n{ORIGINAL}\n\n\n2\n\n\napp\n\n"
# engine, region, account, cluster, stream, the choice (1), original, clone, password source, secret,
# schemas, SNS topic.
MYSQL_SECRET = f"aurora-mysql\n\n\n{CLUSTER}\n\n\n{ORIGINAL}\n\n1\n{SECRET}\napp\n\n"
# The first install's line 1 for a clone (G03-configure-end).
WRITTEN = "done: the configuration is written, for a clone made on the cut over day"


class Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


class Typed:
    """getpass: the answers in order; records the prompts."""

    def __init__(self, *answers: str) -> None:
        self.answers = list(answers)
        self.prompts: list[str] = []

    def __call__(self, prompt: str = "Password: ", stream: Any = None) -> str:
        self.prompts.append(prompt)
        return self.answers.pop(0)


@pytest.fixture
def etc() -> Iterator[Path]:
    """A directory as long as the service's (/etc/dsql-fallback-replicator), so that the screens
    wrap as they do on the host and the goldens can name that one."""
    root = Path(tempfile.mkdtemp(prefix="dfr-configure-t-", dir="/tmp"))
    assert len(str(root)) == len(ETC)
    try:
        yield root
    finally:
        shutil.rmtree(root)


@pytest.fixture(autouse=True)
def _quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_cmd, "unit_phase", lambda: "never")
    monkeypatch.setattr(config_cmd, "replication_started", lambda cfg, environ, **kw: None)
    monkeypatch.setattr(config_cmd, "_is_root", lambda: True)
    monkeypatch.setattr(configure_cmd, "_is_root", lambda: False)
    monkeypatch.setattr(activity, "_notes", [])
    activity.configure(None, False)

    def no_aws(path: Path, *, service: bool, teardown: bool = False) -> Any:
        raise AssertionError("bare dfr's decider reads AWS: a test stubs configure_cmd.host_answer")

    monkeypatch.setattr(configure_cmd, "host_answer", no_aws)


def _again(path: Path, words: str = "configure") -> str:
    """The program with the file, as a refusal names it for a file other than the service's."""
    return f"{BINARY} {path} {words}"


def _screen(text: str, etc: Path) -> str:
    return text.replace(str(etc), ETC)


def between_markers(block: list[str]) -> list[str]:
    """``block`` (lines at indent 4) as a screen prints it to be copied: from 2 lines on, between
    the copy markers at indent 2 (R-A of the 2026-12-08 output batch)."""
    return [copy_marker(len(block), indent=2), *block, copy_marker(None, indent=2)] if len(block) > 1 else block


def _outside_markers(lines: list[str]) -> list[str]:
    """The lines of a screen that are not in a block to copy (between ``-- copy from here`` and
    ``-- to here``, the markers themselves included)."""
    outside: list[str] = []
    inside = False
    for line in lines:
        marker = line.strip()
        if marker.startswith("-- copy from here: "):
            inside = True
        elif marker.startswith("-- to here "):
            inside = False
        elif not inside:
            outside.append(line)
    return outside


def _left_to_do(path: Path) -> str:
    """The edit's next: for a file other than the service's: bare dfr for that file, its one
    command (wrapped, so between the copy markers)."""
    from dsql_fallback_replicator.cli.output import next_block

    lines = next_block("see what is left to do", alone(str(path)))
    assert lines[0] == "next: [host] see what is left to do:"
    return "".join(f"{line}\n" for line in lines)


def configure(target: Path, answers: str, *, word: str = "", typed: Optional[Typed] = None,
              environ: Optional[dict[str, str]] = None, gate: Optional[str] = "ask", mysql: bool = True,
              out: Optional[Any] = None, wrapper: bool = False, stdin: Optional[Terminal] = None,
              record: Optional[list[str]] = None, state: Optional[Path] = None) -> tuple[int, str, str]:
    """dfr configure for ``target`` in a fake terminal. ``word``: what the gate's input holds (it
    is never read: configure asks no final question). ``record``: the activity record is appended
    to it (the command run under a capture, as main runs it). ``state``: the state directory
    (default an empty one beside the file: no teardown recorded)."""
    screen = out if out is not None else Terminal()
    err = io.StringIO()
    environ = {"DFR_ENV_FILE": str(target.parent / "env"), **(environ or {})}
    capture = activity.Capture() if record is not None else None
    saved = (sys.stdout, sys.stderr)
    if capture is not None:
        sys.stdout, sys.stderr = screen, err
        capture.start()
    try:
        code = configure_cmd.run_configure(
            sys.stdout if capture else screen, stdin=stdin or Terminal(answers), err=sys.stderr if capture else err,
            place=PLACE, instance_id=INSTANCE, target=configure_cmd.ConfigTarget(target, wrapper), environ=environ,
            gate=Gate(gate, Terminal(word), screen) if gate else Gate("go"), getpass=typed or Typed(),
            has_mysql=lambda env: mysql, state=state or target.parent / "state")
    finally:
        if capture is not None:
            assert record is not None
            record.append(capture.stop())
        sys.stdout, sys.stderr = saved
    return code, screen.getvalue() if out is None else "", err.getvalue()


def _installed(directory: Path, name: str = "config.yaml", extra: Optional[dict[str, Any]] = None) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["clone_of"] = "app"
    data["observability"] = {"activity_log": None}
    for section, values in (extra or {}).items():
        data.setdefault(section, {}).update(values)
    path = directory / name
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    path.chmod(0o640)
    return path


def _written_part(record: str, etc: Path) -> list[str]:
    """The record's lines from ``wrote …`` (the removed preview's) up to the screen's line 1."""
    text = _screen(record, etc)
    return ("wrote " + text.split("\nwrote ", 1)[1].split(f"\n{WRITTEN}", 1)[0]).splitlines()


# --------------------------------------------------------------------------- the first install (§6.2)

def test_the_first_install_asks_nothing_after_the_last_answer_and_installs_it_with_the_password(
        etc: Path) -> None:
    target = etc / "config.yaml"
    typed = Typed(PASSWORD, PASSWORD)
    record: list[str] = []
    code, screen, err = configure(target, POSTGRES_ENV, typed=typed, record=record)
    assert code == 0
    assert err.startswith(configure_cmd.INTRO_NEW + "\n")
    assert typed.prompts == ["Password for DFR_TARGET_PASSWORD (not shown; Enter: set it later): ", "Again: "]
    # The questions end with one blank line (re-test Q-21): the terminal echoes the last answer's
    # Enter, the stub getpass writes nothing.
    assert err.endswith(": \n")
    # G03-configure-end: no preview and no question (decision 2); line 1 says what was written,
    # one next: and canonical 2's block, between the copy markers.
    block = configure_cmd._indented(admin_shell_setup(INSTANCE, "ap-northeast-2", "prepare", str(target)))
    assert block[0].startswith("    ")             # at the commands' indent: the markers at 2
    assert _screen(screen, etc) == _screen(
        f"{WRITTEN}\n\nnext: [admin shell] create the AWS resources:\n"
        + "".join(f"{line}\n" for line in between_markers(block)), etc)
    assert "Type yes" not in screen + err and "would write" not in screen and "✓" not in screen
    assert rendered_problems(screen, strict_width=True) == []
    # What was installed: the answers, 0640, loaded as run would read it; the password in the env file.
    assert stat.S_IMODE(target.stat().st_mode) == 0o640
    data = yaml.safe_load(target.read_text())
    assert data["target"]["credentials"] == {"username": "postgres", "password_env": "DFR_TARGET_PASSWORD"}
    assert parse((etc / "env").read_text()) == {"DFR_TARGET_PASSWORD": PASSWORD}
    assert PASSWORD not in screen + err + record[0]
    assert activity._notes == [f"wrote {target}", f"set DFR_TARGET_PASSWORD in {etc / 'env'}"]
    assert not [p for p in etc.iterdir() if p.name.endswith(".dfr-new")]
    # The record keeps every answer as typed (Enter as "(Enter)") and what the preview showed: the
    # file with its owner and mode, every value (the ones nobody was asked for too), the password.
    from dsql_fallback_replicator.cli.password_cmd import owner_text

    kept = _screen(record[0], etc)
    assert "Target engine (aurora-mysql or aurora-postgresql): aurora-postgresql\n" in kept
    assert "AWS Region [ap-northeast-2]: (Enter)\n" in kept
    assert "Type 1 or 2 [1]: 2\n" in kept
    assert _written_part(record[0], etc) == [
        f"wrote {ETC}/config.yaml (a new file; owner",
        f"{configure_cmd._user()}, mode 0640):",
        "  target.engine                    aurora-postgresql",
        "  target.host",
        f"    {CLONE}",
        "  target.clone_of                  app",
        "  target.database                  postgres",
        "  target.credentials.username      postgres",
        "  target.credentials.password_env  DFR_TARGET_PASSWORD",
        f"  source.cluster_id                {CLUSTER}",
        "  source.kinesis_stream_arn",
        "    arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc",
        "  source.database_role             admin",
        "  mapping.include_schemas          [app]",
        "  observability.sns_topic_arn      (none: nobody is told)",
        "  DFR_TARGET_PASSWORD",
        f"    in {ETC}/env, a new variable",
        "password written: DFR_TARGET_PASSWORD in",
        f"  {ETC}/env ({owner_text(etc / 'env')})"]
    # Under the log's "    | " (6 cells) the record's own lines fit 76 too.
    assert all(len(line) <= configure_cmd.RECORD_WIDTH for line in _written_part(record[0], etc))
    assert f"\n{WRITTEN}\n\nnext: [admin shell] create the AWS resources:\n" in kept


def test_a_long_value_is_alone_on_its_line_in_the_record(etc: Path) -> None:
    record: list[str] = []
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, record=record)
    assert code == 0 and SECRET not in screen
    lines = _written_part(record[0], etc)
    index = lines.index("  target.credentials.secret_arn")
    assert lines[index + 1] == f"    {SECRET}"
    assert all(len(line) <= configure_cmd.RECORD_WIDTH or len(line.split()) == 1 for line in lines)
    assert "  policy.fractional_seconds      round" in lines


def test_after_the_last_answer_it_writes_and_reads_no_more_input(etc: Path) -> None:
    """No final question (G03-configure-confirm-retry): neither its yes nor its no is waited for;
    a stray Enter after the last answer stays unread (the shell prompt gets it)."""
    stdin = Terminal(MYSQL_SECRET + "\n")
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="no\n", stdin=stdin)
    assert code == 0 and screen.startswith(f"{WRITTEN}\n\n")
    assert (etc / "config.yaml").exists()
    assert stdin.read() == "\n"
    # Line 1 and every line outside the copy markers: no question's answer, no stop. The bootstrap
    # block between them has its own "stopped: no whole script came from the host" (canonical 2).
    lines = screen.splitlines()
    assert lines[0] == WRITTEN
    outside = _outside_markers(lines)
    assert len(outside) < len(lines)
    assert not any("expected yes or no" in line or "stopped" in line for line in outside), screen


def test_dfr_no_prompt_holds_nothing_back_now_that_configure_asks_no_final_question(etc: Path) -> None:
    """DFR_NO_PROMPT=1 in a terminal (the gate's preview): there is no question to hold back, so
    the answers are written as without it (the dry run of the old preview is gone, G03)."""
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, gate="preview")
    assert code == 0 and screen.startswith(f"{WRITTEN}\n") and (etc / "config.yaml").exists()
    assert "dry run" not in screen
    path = _installed(etc, "installed.yaml", extra={"target": {"host": CLONE}})
    code, screen, _ = configure(path, "\n" * 11 + "billing\n\n", gate="preview")
    assert code == 0 and screen.startswith("done: mapping.include_schemas is now [billing]\n")
    assert (etc / "installed.d" / "90-local.yaml").exists()


def test_as_root_it_installs_root_dfr_0640(etc: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Through the wrapper (as root): owner root, group dfr, mode 0640, given to the descriptor."""
    chowned: list[tuple[int, int, int]] = []
    monkeypatch.setattr(configure_cmd, "_is_root", lambda: True)
    monkeypatch.setattr(envfile, "service_owner", lambda: (0, 4242))
    monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: chowned.append((fd, uid, gid)))
    record: list[str] = []
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, environ={"SUDO_USER": "ssm-user"}, wrapper=True,
                                record=record)
    assert code == 0 and screen.startswith(f"{WRITTEN}\n")
    assert "(a new file; owner root, group dfr, mode 0640):" in " ".join(record[0].split())
    assert [(uid, gid) for _, uid, gid in chowned] == [(0, 4242)]
    assert stat.S_IMODE((etc / "config.yaml").stat().st_mode) == 0o640
    head = (etc / "config.yaml").read_text().splitlines()[0]
    assert head.endswith(" as ssm-user.") and "written by dfr configure on " in head


def test_through_the_wrapper_it_needs_root(etc: Path) -> None:
    with pytest.raises(ConfigError, match="writes the configuration as root: run it through dfr") as refused:
        configure(etc / "config.yaml", MYSQL_SECRET, wrapper=True)
    assert [c.text for c in refused.value.commands] == ["dfr configure"]
    assert not (etc / "config.yaml").exists()


def test_a_configuration_that_appears_meanwhile_is_never_written_over(etc: Path) -> None:
    """The no-clobber link: a file written by someone else while the last answer was typed stays."""
    target = etc / "config.yaml"

    class Meanwhile(Terminal):
        def readline(self, *args: Any) -> str:
            line = super().readline(*args)
            if self.tell() == len(self.getvalue()):          # the last answer
                target.write_text("someone else's\n")
            return line

    with pytest.raises(ReplicatorError, match="nothing was written") as refused:
        configure_cmd.run_configure(Terminal(), stdin=Meanwhile(MYSQL_SECRET), err=io.StringIO(), place=PLACE,
                                    target=configure_cmd.ConfigTarget(target),
                                    environ={"DFR_ENV_FILE": str(etc / "env")},
                                    gate=Gate("ask", Terminal(), Terminal()), has_mysql=lambda env: True,
                                    state=etc / "state")
    assert refused.value.exit_code == ExitCode.RUNTIME_ERROR
    assert target.read_text() == "someone else's\n"
    assert not [p for p in etc.iterdir() if p.name.endswith(".dfr-new")]


def test_a_directory_it_cannot_write_is_refused_before_the_questions(etc: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    stdin = Terminal(MYSQL_SECRET)
    with pytest.raises(ConfigError) as refused:
        configure_cmd.run_configure(Terminal(), stdin=stdin, err=io.StringIO(),
                                    target=configure_cmd.ConfigTarget(etc / "missing" / "rehearsal.yaml"),
                                    environ={})
    assert refused.value.what.endswith(": the directory is not there")
    assert refused.value.action == "write it elsewhere and install it (runbook, Rehearsal before the cut over)"
    assert stdin.tell() == 0                             # nothing was asked
    monkeypatch.setattr(os, "access", lambda path, mode: False)
    with pytest.raises(ConfigError) as service:
        configure_cmd.run_configure(Terminal(), stdin=Terminal(MYSQL_SECRET), err=io.StringIO(),
                                    target=configure_cmd.ConfigTarget(Path(HOST_CONFIG)), environ={})
    assert [c.text for c in service.value.commands] == ["dfr configure"]


# --------------------------------------------------------------------------- a <stem>.d left over (rank 8, qw7)

CLONE_HEADER = "# dsql-fallback-replicator: written by dfr setup clone on 2026-11-20T05:02:11Z through Session Manager.\n"
LOCAL_HEADER = "# dsql-fallback-replicator: written by dfr config set on 2026-11-20T05:02:11Z as ssm-user.\n"
EARLIER_CLONE = (CLONE_HEADER + "target:\n  host: old-fallback.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com\n"
                 "baseline:\n  cutover_at: '2026-11-20T05:00:00Z'\n")


def _drop_in(directory: Path, name: str, text: str, *, changed: Optional[float] = None) -> Path:
    directory.mkdir(mode=0o750, exist_ok=True)
    path = directory / name
    path.write_text(text)
    path.chmod(0o640)
    if changed is not None:
        os.utime(path, (changed, changed))
    return path


def _refused(target: Path, *, service: bool = False,
             verbose: bool = False) -> tuple[ConfigError, str, Terminal]:
    """dfr configure for ``target`` refused before its questions: the error, its screen (the
    service's directory named) and the input it did not read. No teardown is recorded (an empty
    state directory) unless a test says so."""
    from dsql_fallback_replicator.cli.output import format_error

    stdin = Terminal(MYSQL_SECRET)
    err = io.StringIO()
    with pytest.raises(ConfigError) as refused:
        configure_cmd.run_configure(Terminal(), stdin=stdin, err=err, place=PLACE, instance_id=INSTANCE,
                                    target=configure_cmd.ConfigTarget(target), environ={},
                                    gate=Gate("ask", Terminal("yes\n"), Terminal()), has_mysql=lambda env: True,
                                    state=target.parent / "state")
    assert err.getvalue() == ""                          # not even the questions' first line
    return refused.value, _screen(format_error(refused.value, verbose=verbose), target.parent), stdin


@pytest.fixture
def service_file(etc: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``etc``'s config.yaml as the service's file (its commands as on the host: sudo, dfr configure)."""
    from dsql_fallback_replicator.config import layers

    path = etc / "config.yaml"
    monkeypatch.setattr(configure_cmd, "HOST_CONFIG", str(path))
    monkeypatch.setattr(layers, "HOST_CONFIG", str(path))
    return path


# G03-configure-leftover-refusal's "!" row: shown only when no teardown is recorded for the file.
NOT_RECORDED = "  ! no teardown recorded: if config.yaml was moved by mistake, put it back\n"


def test_a_leftover_clone_drop_in_without_config_yaml_refuses_before_the_interview(etc: Path,
                                                                                   service_file: Path) -> None:
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE)
    error, screen, stdin = _refused(service_file)
    assert error.exit_code == ExitCode.CONFIG_ERROR
    # G03-configure-leftover-refusal: line 1 says what is there, one ✗ row per file (who wrote it),
    # and, with no teardown recorded, the ! row that makes "put it back" visible.
    assert screen == (
        "refused: config.d still has values dfr wrote for an earlier config.yaml\n"
        "  ✗ 50-clone.yaml, written by dfr setup clone\n"
        + NOT_RECORDED +
        "\n"
        "next: [host] move it aside, then configure again:\n"
        f"{copy_marker(4, indent=2)}\n"
        f"    D={ETC}/set-aside-$(date -u +%Y%m%d-%H%M)\n"
        '    sudo mkdir "$D"\n'
        f'    sudo mv {ETC}/config.d/50-clone.yaml "$D"/\n'
        "    dfr configure\n"
        f"{copy_marker(None, indent=2)}")
    assert [c.text for c in error.commands][-1] == "dfr configure"        # it asks: the last line
    assert stdin.tell() == 0                                               # nothing was asked
    assert not service_file.exists() and not (etc / "env").exists()
    assert (etc / "config.d" / "50-clone.yaml").read_text() == EARLIER_CLONE
    assert problems(error.commands) == []
    assert rendered_problems(screen, strict_width=True) == []
    # When it was written, what it sets, and the other way are the full rendering's (the record).
    _, full, _ = _refused(service_file, verbose=True)
    assert ("  why: 50-clone.yaml (written by dfr setup clone on 2026-11-20 05:02 UTC)\n"
            "       sets target.host and baseline.cutover_at\n") in full
    assert f"or, if {ETC}/config.yaml was moved or deleted" in " ".join(full.split())


def test_after_a_recorded_teardown_the_refusal_keeps_one_action(etc: Path, service_file: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    """A real teardown recorded for the file: the drop-ins are a taken-down fallback's, and the
    screen has no "put it back" row (the main path keeps one action)."""
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE)
    monkeypatch.setattr(configure_cmd, "_teardown_recorded", lambda state, path: True)
    _, screen, stdin = _refused(service_file)
    assert screen.startswith("refused: config.d still has values dfr wrote for an earlier config.yaml\n"
                             "  ✗ 50-clone.yaml, written by dfr setup clone\n\nnext: [host] move it aside")
    assert "no teardown recorded" not in screen and stdin.tell() == 0


def test_a_leftover_90_local_by_dfr_config_set_refuses_too(etc: Path, service_file: Path) -> None:
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n"
             "mapping:\n  include_schemas: [app, billing]\npolicy:\n  lag_threshold_seconds: 30\n"
             "  lag_window_seconds: 120\nobservability: {}\n")
    error, screen, stdin = _refused(service_file)
    assert "  ✗ 90-local.yaml, written by dfr config set\n" in screen
    # Up to 4 keys named, a list (or an empty mapping) one key; more counted: the record's.
    _, full, _ = _refused(service_file, verbose=True)
    assert ("  why: 90-local.yaml (written by dfr config set on 2026-11-20 05:02 UTC)\n"
            "       sets concurrency.workers, mapping.include_schemas,\n"
            "       policy.lag_threshold_seconds and 2 more\n") in full
    assert stdin.tell() == 0 and not service_file.exists()
    assert rendered_problems(screen, strict_width=True) == []


def test_every_leftover_drop_in_of_the_tool_is_a_row(etc: Path, service_file: Path) -> None:
    _drop_in(etc / "config.d", "20-site.yaml", "policy:\n  lag_threshold_seconds: 30\n")
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE)
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n")
    error, screen, _ = _refused(service_file)
    assert [line for line in screen.splitlines() if line.startswith("  ✗ ")] == [
        "  ✗ 50-clone.yaml, written by dfr setup clone", "  ✗ 90-local.yaml, written by dfr config set"]
    # Only the tool's files move (UX-3 of batch A's review): the operator's 20-site.yaml keeps
    # applying, and the done screen names it in a ! row.
    assert error.action == "move them aside, then configure again"
    assert [c.text for c in error.commands][2] == (
        f'sudo mv {etc}/config.d/50-clone.yaml {etc}/config.d/90-local.yaml "$D"/')
    assert "20-site.yaml" not in screen + " ".join(c.text for c in error.commands)
    assert rendered_problems(screen, strict_width=True) == []


def test_the_moves_printed_leave_the_operator_s_drop_in_applying(etc: Path) -> None:
    """The refusal's commands, run (the date's directory as it makes it): the tool's files are in
    the new directory, the operator's stays, and configure then goes on to its questions, the done
    screen naming the operator's file over the new one."""
    target = etc / "rehearsal.yaml"
    _drop_in(etc / "rehearsal.d", "10-site.yaml", "concurrency:\n  workers: 3\n")
    _drop_in(etc / "rehearsal.d", "50-clone.yaml", EARLIER_CLONE)
    error, _, _ = _refused(target)
    script = "\n".join(c.text for c in error.commands[:-1]) + "\n"
    done = subprocess.run(["bash", "-euc", script], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
    aside = [path for path in etc.iterdir() if path.name.startswith("set-aside-")]
    assert len(aside) == 1 and re.fullmatch(r"set-aside-\d{8}-\d{4}", aside[0].name)
    assert sorted(p.name for p in aside[0].iterdir()) == ["50-clone.yaml"]
    assert sorted(p.name for p in (etc / "rehearsal.d").iterdir()) == ["10-site.yaml"]
    code, screen, _ = configure(target, MYSQL_SECRET)
    assert code == 0
    assert screen.startswith(f"{WRITTEN}\n  ! 10-site.yaml still applies over it (sets concurrency.workers)\n\n")


def test_a_rehearsal_s_leftover_drop_in_gets_no_sudo(etc: Path) -> None:
    target = etc / "rehearsal.yaml"
    _drop_in(etc / "rehearsal.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n")
    error, screen, stdin = _refused(target)
    assert [c.text for c in error.commands] == [
        f"D={etc}/set-aside-$(date -u +%Y%m%d-%H%M)", 'mkdir "$D"', f'mv {etc}/rehearsal.d/90-local.yaml "$D"/',
        _again(target)]
    # Line 1 never wraps: the longer file name takes the shorter form, the ! row too.
    assert screen.startswith("refused: rehearsal.d still has values dfr wrote before\n"
                             "  ✗ 90-local.yaml, written by dfr config set\n"
                             "  ! no teardown recorded: if rehearsal.yaml was moved, put it back\n\n"
                             "next: [host] move it aside, then configure again:\n")
    assert "sudo" not in screen and stdin.tell() == 0 and not target.exists()
    assert problems(error.commands) == [] and rendered_problems(screen, strict_width=True) == []


def test_a_tool_drop_in_that_sets_nothing_does_not_refuse(etc: Path) -> None:
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER)
    record: list[str] = []
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, record=record)
    # It sets nothing: no ! row on the screen; the record names it under what stays.
    assert code == 0 and screen.startswith(f"{WRITTEN}\n\nnext: ")
    assert ("config.d stays and applies over it:\n"
            "  · 90-local.yaml (written by dfr config set on 2026-11-20 05:02 UTC)\n"
            "    sets nothing\n") in record[0]


def test_an_operator_drop_in_is_a_row_on_the_done_screen_and_the_record_says_when_it_changed(
        etc: Path) -> None:
    changed = datetime(2026, 11, 2, 8, 14, tzinfo=timezone.utc).timestamp()
    _drop_in(etc / "config.d", "10-site.yaml", "concurrency:\n  workers: 3\n", changed=changed)
    record: list[str] = []
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, record=record)
    assert code == 0
    assert screen.startswith(f"{WRITTEN}\n"
                             "  ! 10-site.yaml still applies over it (sets concurrency.workers)\n"
                             "\n"
                             "next: [admin shell] create the AWS resources:\n")
    # The record (its lines within 70 cells, the log's prefix before them) says when it changed.
    assert "  observability.sns_topic_arn    (none: nobody is told)\nconfig.d stays and applies over it:\n" \
        in record[0]
    assert ("config.d stays and applies over it: · 10-site.yaml (not written by dfr; changed on 2026-11-02 "
            "08:14 UTC) sets concurrency.workers done: ") in " ".join(record[0].split())
    assert (etc / "config.yaml").exists()                 # written: the operator's file stays
    assert rendered_problems(screen, strict_width=True) == []


def test_a_50_clone_yaml_without_the_header_is_the_operator_s(etc: Path) -> None:
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE.removeprefix(CLONE_HEADER))
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET)
    # Its two keys would pass 76 columns: the row counts them (every key is in the record).
    assert code == 0
    assert screen.splitlines()[1] == "  ! 50-clone.yaml still applies over it (sets target.host and 1 more)"
    assert rendered_problems(screen, strict_width=True) == []


def test_without_the_mysql_client_or_a_password_the_end_screen_is_the_same(etc: Path) -> None:
    """G03-configure-end-no-mysql-client: the client is asked for when dfr shell needs it, and the
    password when check and start do (they refuse without it, with the set-password command): the
    end screen names neither."""
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, mysql=False)
    assert code == 0 and screen.startswith(f"{WRITTEN}\n\nnext: [admin shell] create the AWS resources:\n")
    assert "mariadb" not in screen and "mysql client" not in screen
    (etc / "config.yaml").unlink()
    _, with_client, _ = configure(etc / "config.yaml", MYSQL_SECRET, mysql=True)
    assert screen == with_client
    record: list[str] = []
    code, screen, _ = configure(etc / "pg.yaml", POSTGRES_ENV, typed=Typed(""), record=record)
    assert code == 0 and not (etc / "env").exists()
    assert screen.startswith(f"{WRITTEN}\n\nnext: [admin shell] create the AWS resources:\n")
    assert "set-password" not in screen
    assert f"  DFR_TARGET_PASSWORD\n    in {ETC}/env, not set yet (Enter)\n" in _screen(record[0], etc)


# --------------------------------------------------------------------------- where it writes, stdout (§6.1)

@pytest.mark.parametrize("service", [True, False])
def test_stdout_a_pipe_is_refused_and_nothing_is_asked(etc: Path, service: bool) -> None:
    """The refusal names the command for the file it was given: dfr configure for the service's,
    the program with FILE for a rehearsal's (never the service's by mistake)."""
    path = Path(HOST_CONFIG) if service else etc / "config.yaml"
    read, write = os.pipe()
    stdin = Terminal(MYSQL_SECRET)
    with os.fdopen(read) as _, os.fdopen(write, "w") as out:
        with pytest.raises(ConfigError, match="^standard output is a pipe, not a terminal$") as refused:
            configure_cmd.run_configure(out, stdin=stdin, err=io.StringIO(),
                                        target=configure_cmd.ConfigTarget(path), environ={})
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    # A refusal before anything was asked: line 1 "refused:", no details: line, the why the record's.
    assert refused.value.kind == "refused" and refused.value.action == "run it without the pipe"
    assert refused.value.why == "its screen goes to standard output"
    assert format_error(refused.value).splitlines()[0] == "refused: standard output is a pipe, not a terminal"
    assert [c.text for c in refused.value.commands] == ["dfr configure" if service else _again(path)]
    assert problems(refused.value.commands) == []
    assert stdin.tell() == 0 and not (etc / "config.yaml").exists()


def test_standard_input_not_a_terminal_is_refused_with_the_command_for_the_file(etc: Path) -> None:
    with pytest.raises(ConfigError, match="^the questions need a terminal$") as refused:
        configure_cmd.run_configure(Terminal(), stdin=io.StringIO(MYSQL_SECRET), err=io.StringIO(),
                                    target=configure_cmd.ConfigTarget(etc / "rehearsal.yaml"), environ={})
    assert refused.value.commands[0].text == _again(etc / "rehearsal.yaml")
    assert refused.value.kind == "refused" and refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert not (etc / "rehearsal.yaml").exists()


def test_the_target_is_the_file_named_and_installed_is_judged_from_it(etc: Path) -> None:
    service = configure_cmd.ConfigTarget.of(None, {"DFR_WRAPPER": "1"})
    assert service == configure_cmd.ConfigTarget(Path(HOST_CONFIG), True) and service.service
    assert service.config is None
    rehearsal = configure_cmd.ConfigTarget.of(str(etc / "rehearsal.yaml"), {})
    assert rehearsal.path == etc / "rehearsal.yaml" and not rehearsal.wrapper and not rehearsal.service
    assert not rehearsal.installed and rehearsal.config == str(etc / "rehearsal.yaml")
    _installed(etc, "rehearsal.yaml")
    assert rehearsal.installed


def test_with_a_file_already_there_stdout_into_a_file_is_refused(etc: Path) -> None:
    path = _installed(etc)
    with open(etc / "out.yaml", "w") as out:
        with pytest.raises(ConfigError, match="a configuration is installed") as refused:
            configure_cmd.run_configure(out, stdin=Terminal("\n" * 12), err=io.StringIO(),
                                        target=configure_cmd.ConfigTarget(path), environ={})
    assert [c.text for c in refused.value.commands] == [_again(path)]
    assert (etc / "out.yaml").read_text() == ""


# --------------------------------------------------------------------------- with a configuration installed (§6.3)

def test_installed_the_changed_answers_go_into_90_local_and_config_yaml_stays(etc: Path) -> None:
    """§6.3: the changed answers and the env file's password written after the last answer, no
    question; line 1 says the change, the record what changed (before and after) and its undo;
    config.yaml is never rewritten."""
    path = _installed(etc, extra={"target": {"host": CLONE}})
    before = path.read_bytes()
    # engine, region, account, cluster, stream, the choice (1), original, clone, database, password
    # source (2), user, variable, schemas, SNS topic
    answers = "\n" * 9 + "2\n\n\napp,billing\n\n"
    record: list[str] = []
    code, screen, err = configure(path, answers, typed=Typed(PASSWORD, PASSWORD), record=record)
    assert code == 0
    assert err.startswith(configure_cmd.INTRO_EDIT + "\n")
    # A file other than the service's: bare dfr for it is the next step.
    assert screen == "done: changed 4 values\n\n" + _left_to_do(path)
    assert rendered_problems(screen, strict_width=True) == []
    kept = _screen(record[0], etc)
    assert "the changed answers go into config.d/90-local.yaml\n" in kept
    assert "changed in config.d/90-local.yaml (a new file):\n" in kept
    assert kept.count("  mapping.include_schemas          [] (default) → [app, billing]\n") == 1
    assert f"password written: DFR_TARGET_PASSWORD in\n  {ETC}/env (" in kept
    assert f"to undo the configuration change:\n{copy_marker(3, indent=2)}\n    dfr config set " in kept
    assert PASSWORD not in kept + screen + err
    assert path.read_bytes() == before
    local = yaml.safe_load((etc / "config.d" / "90-local.yaml").read_text())
    assert local["mapping"] == {"include_schemas": ["app", "billing"]}
    assert local["target"]["credentials"]["password_env"] == "DFR_TARGET_PASSWORD"
    assert parse((etc / "env").read_text()) == {"DFR_TARGET_PASSWORD": PASSWORD}
    assert (etc / "config.d" / "90-local.yaml").read_text().startswith(
        "# dsql-fallback-replicator: written by dfr configure on ")


def test_installed_a_rehearsal_s_file_edits_its_own_drop_in(etc: Path) -> None:
    """prog FILE configure, FILE present: FILE's <stem>.d/90-local.yaml, not the service's."""
    path = _installed(etc, "rehearsal.yaml", extra={"target": {"host": CLONE}})
    answers = "\n" * 10 + "\n" + "billing\n\n"
    record: list[str] = []
    code, screen, _ = configure(path, answers, record=record)
    assert code == 0 and screen == "done: mapping.include_schemas is now [billing]\n\n" + _left_to_do(path)
    assert (etc / "rehearsal.d" / "90-local.yaml").exists() and not (etc / "config.d").exists()
    assert "changed in rehearsal.d/90-local.yaml (a new file):" in record[0]


def test_installed_one_long_change_is_named_on_line_1_and_its_values_kept_in_the_record(etc: Path) -> None:
    """A change whose values do not fit line 1 is named by its key; before and after are the
    record's (G03-configure-edit-change-written)."""
    path = _installed(etc, extra={"target": {"host": CLONE}})
    other = SECRET.replace("AbC123", "XyZ789")
    # engine, region, account, cluster, stream, the choice (1), original, clone, database, password
    # source, secret
    answers = "\n" * 9 + f"1\n{other}\n\n\n"
    record: list[str] = []
    code, screen, _ = configure(path, answers, word="\n", record=record)
    assert code == 0 and screen.startswith("done: changed target.credentials.secret_arn\n\nnext: ")
    assert other not in screen
    assert f"  target.credentials.secret_arn\n    before:" in record[0]
    assert f"    after:\n      {other}\n" in record[0]
    assert yaml.safe_load((etc / "config.d" / "90-local.yaml").read_text())["target"]["credentials"] == {
        "secret_arn": other}


def _decided(monkeypatch: pytest.MonkeyPatch, note: str, *commands: Command, state: str = "running",
             block: tuple[str, ...] = (), label: Optional[str] = None,
             reads: Optional[dict[str, str]] = None) -> list[tuple[Path, bool]]:
    """Bare dfr's decider stubbed (no AWS read): its answer for the host, as next_cmd gives it,
    and what it read (``reads``)."""
    asked: list[tuple[Path, bool]] = []
    answer = next_cmd.Next(state, "", note=note, commands=commands, block=block, label=label)

    def host_answer(path: Path, *, service: bool, teardown: bool = False) -> Any:
        asked.append((path, teardown))
        return (None if teardown else answer), (reads or {"unit": "active since 03:05 UTC"})

    monkeypatch.setattr(configure_cmd, "host_answer", host_answer)
    return asked


def test_installed_on_the_service_s_file_the_next_step_is_bare_dfr_s(etc: Path, service_file: Path,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """G03-configure-edit-change-written: the next: comes from bare dfr's decider for the state the
    write leaves (replication running: restart it to apply it), so the two screens never disagree;
    what it read is the record's."""
    _installed(etc, extra={"target": {"host": CLONE}})
    asked = _decided(monkeypatch, "restart replication to apply it:", dfr("start"))
    record: list[str] = []
    code, screen, _ = configure(service_file, "\n" * 11 + "app,billing\n\n", record=record)
    assert code == 0
    assert screen == ("done: mapping.include_schemas is now [app, billing]\n"
                      "\n"
                      "next: [host] restart replication to apply it:\n"
                      "    dfr start\n")
    # Once, after the write (R-01's teardown rows are read only when a teardown record stands).
    assert asked == [(service_file, False)]
    assert "next chosen from:\n  unit: active since 03:05 UTC\n" in record[0]
    assert rendered_problems(screen, strict_width=True) == []


def test_installed_a_step_that_waits_for_a_command_in_progress_takes_bare_dfr_s_label(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """next_cmd.let_it_finish's short label (Next.label) is the next:'s, as on bare dfr's screen;
    its note (operation.way_out's whole sentence) stays --json's."""
    from dsql_fallback_replicator.meta import operation

    _installed(etc, extra={"target": {"host": CLONE}})
    _decided(monkeypatch, operation.FINISH_NOTE, dfr("status"), label="let it finish; see when it ends")
    code, screen, _ = configure(service_file, "\n" * 11 + "app,billing\n\n")
    assert code == 0
    assert screen == ("done: mapping.include_schemas is now [app, billing]\n"
                      "\n"
                      "next: [host] let it finish; see when it ends:\n"
                      "    dfr status\n")
    assert operation.FINISH_NOTE not in screen


def test_installed_a_new_sns_topic_runs_the_preparation_again_first(etc: Path, service_file: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """A key the host's policy was written from (the SNS topic): the preparation again is the next
    step, before what bare dfr would say (it cannot see the policy)."""
    _installed(etc, extra={"target": {"host": CLONE}})
    _decided(monkeypatch, "see how it is doing:", dfr("status"))
    code, screen, _ = configure(service_file, "\n" * 12 + TOPIC + "\n")
    assert code == 0
    # The ARN does not fit line 1 after "is now": the key alone.
    assert screen.startswith("done: changed observability.sns_topic_arn\n\n"
                             "next: [admin shell] run the preparation again:\n"
                             "    cd ~/dfr-setup && ./dfr-run prepare")
    assert "dfr status" not in screen and rendered_problems(screen, strict_width=True) == []


def test_installed_a_preparation_key_before_any_preparation_gives_bare_dfr_s_first_preparation(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Retest P3: no preparation has run since the teardown, so bare dfr's own next step is the
    first preparation (its block): configure gives that one, never "run the preparation again"
    with a script that is not there yet; the two screens agree."""
    _installed(etc, extra={"target": {"host": CLONE}})
    block = ("mkdir -p ~/dfr-setup && cd ~/dfr-setup", "./dfr-run prepare")
    asked = _decided(monkeypatch, "create the AWS resources:", state="aws_missing", block=block)
    code, screen, _ = configure(service_file, "\n" * 12 + TOPIC + "\n")
    assert code == 0 and asked == [(service_file, False)]
    assert screen.startswith("done: changed observability.sns_topic_arn\n\n"
                             "next: [admin shell] create the AWS resources:\n"), screen
    assert "run the preparation again" not in screen and "cd ~/dfr-setup && ./dfr-run prepare" not in screen
    assert rendered_problems(screen, strict_width=True) == []


def test_installed_nothing_to_change_asks_nothing(etc: Path, service_file: Path,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    path = _installed(etc, extra={"target": {"host": CLONE}})
    screen = Terminal()
    code, _, err = configure(path, "\n" * 13, out=screen)
    assert code == 0
    # G03-configure-edit-nothing-to-change; on the service's file the next: is bare dfr's.
    _decided(monkeypatch, "see how it is doing:", dfr("status"))
    screen = Terminal()
    code, _, err = configure(service_file, "\n" * 13, out=screen)
    assert code == 0 and screen.getvalue() == ("nothing to do: every answer is the installed value\n"
                                               "\n"
                                               "next: [host] see how it is doing:\n"
                                               "    dfr status\n")
    assert err.endswith(": \n")                      # one blank line after the last answer (re-test Q-21)
    assert not (etc / "config.d").exists()


def test_installed_nothing_to_change_on_another_file_gives_bare_dfr_for_it(etc: Path) -> None:
    path = _installed(etc, "rehearsal.yaml", extra={"target": {"host": CLONE}})
    screen = Terminal()
    code, _, _ = configure(path, "\n" * 13, out=screen)
    assert code == 0 and screen.getvalue() == ("nothing to do: every answer is the installed value\n\n"
                                               + _left_to_do(path))
    assert not (etc / "rehearsal.d").exists()


# A database that exists now (target.existing, batch F): its endpoint and identifier.
EXISTING_HOST = "reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
EXISTING_INSTANCE = "reporting-db.c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"


def _installed_existing(etc: Path, *, engine: str = "aurora-mysql", host: str = EXISTING_HOST,
                        platform: str = "aurora", baseline: Optional[dict[str, Any]] = None) -> Path:
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(engine=engine, host=host, platform=platform, existing="reporting-db")
    if engine == "aurora-postgresql":
        data["target"]["database"] = "app"
    data["baseline"] = baseline or {"mode": "snapshot"}
    data["observability"] = {"activity_log": None}
    path = etc / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    path.chmod(0o640)
    return path


@pytest.mark.parametrize("engine, host, platform, baseline", [
    ("aurora-mysql", EXISTING_HOST, "aurora", {"mode": "snapshot"}),
    ("aurora-postgresql", EXISTING_INSTANCE, "rds",
     {"mode": "declared", "start": "at-timestamp", "cutover_at": "2026-11-30T09:00:00Z"})])
def test_installed_on_a_database_that_exists_now_nothing_to_change_asks_nothing(
        etc: Path, engine: str, host: str, platform: str, baseline: dict[str, Any]) -> None:
    """F-13 (batch F's review): configure run again in existing mode, every answer the installed
    value (Enter at each): nothing to change, nothing written, as in clone mode."""
    path = _installed_existing(etc, engine=engine, host=host, platform=platform, baseline=baseline)
    screen = Terminal()
    code, _, _ = configure(path, "\n" * 30, out=screen)
    assert code == 0 and screen.getvalue() == ("nothing to do: every answer is the installed value\n\n"
                                               + _left_to_do(path))
    assert not (etc / "config.d").exists()


def _configure_host(path: Path, host: str, state: Path) -> int:
    screen, err = Terminal(), io.StringIO()
    return configure_cmd.run_configure(
        screen, stdin=Terminal("\n" * 30), err=err, place=PLACE, instance_id=INSTANCE,
        target=configure_cmd.ConfigTarget(path, False), environ={"DFR_ENV_FILE": str(path.parent / "env")},
        gate=Gate("ask", Terminal("yes\n"), screen), getpass=Typed(), has_mysql=lambda env: True,
        target_host=host, state=state)


def test_target_host_while_a_clone_is_configured_is_refused_before_any_question(etc: Path) -> None:
    """NC-09 through run_configure: --target-host on a configuration whose clone is configured
    (config.d/50-clone.yaml) is refused, nothing asked or written: the fallback comes down first."""
    path = _installed(etc)
    (etc / "config.d").mkdir()
    (etc / "config.d" / "50-clone.yaml").write_text(yaml.safe_dump({"target": {"host": CLONE}}))
    state = etc / "state"
    state.mkdir()
    with pytest.raises(ConfigError) as refused:
        _configure_host(path, EXISTING_HOST, state)
    assert refused.value.what == configure_cmd.CLONE_CONFIGURED
    assert refused.value.why == "dfr configure asked nothing and wrote nothing"
    assert [c.text for c in refused.value.commands] == ["dfr teardown"]
    assert sorted(p.name for p in (etc / "config.d").iterdir()) == ["50-clone.yaml"]


def test_target_host_elsewhere_while_the_target_is_locked_is_refused_before_any_question(
        etc: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """NC-50 through run_configure: init ran on reporting-db with this configuration (its
    existing-init file): --target-host naming another database is refused, nothing asked or
    written; the same host is no change of target and goes on."""
    path = _installed_existing(etc)
    state = etc / "state"
    state.mkdir()
    host_state.write_existing_init(state, database="reporting-db", host=EXISTING_HOST, port=3306,
                                   at=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc), config_path=path)
    other = "billing-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com"
    with pytest.raises(ReplicatorError) as refused:
        _configure_host(path, other, state)
    assert refused.value.what.startswith("init ran on reporting-db (target.existing)"), refused.value.what
    assert not (etc / "config.d").exists()
    assert _configure_host(path, EXISTING_HOST, state) == 0
    assert not (etc / "config.d").exists()


def test_a_first_install_answered_for_a_clone_while_the_target_is_locked_is_refused_after_the_questions(
        etc: Path) -> None:
    """NC-50 after the interview: config.yaml moved away, init's record of reporting-db standing for
    this file, and answers for a clone: refused, nothing written, one blank line after the last
    answer (re-test Q-21)."""
    path = etc / "config.yaml"
    state = etc / "state"
    state.mkdir()
    host_state.write_existing_init(state, database="reporting-db", host=EXISTING_HOST, port=3306,
                                   at=datetime(2026, 12, 1, 5, 0, tzinfo=timezone.utc), config_path=path)
    err = io.StringIO()
    with pytest.raises(ReplicatorError) as refused:
        configure_cmd.run_configure(
            Terminal(), stdin=Terminal(MYSQL_SECRET), err=err, place=PLACE, instance_id=INSTANCE,
            target=configure_cmd.ConfigTarget(path, False), environ={"DFR_ENV_FILE": str(etc / "env")},
            gate=Gate("ask", Terminal("yes\n"), Terminal()), getpass=Typed(), has_mysql=lambda env: True,
            state=state)
    assert refused.value.what.startswith("init ran on reporting-db (target.existing)"), refused.value.what
    assert err.getvalue().endswith(": \n"), err.getvalue()
    assert not path.exists() and not (etc / "config.d").exists()


def test_installed_answers_that_would_make_it_invalid_are_refused(etc: Path,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    path = _installed(etc, extra={"target": {"host": CLONE}})
    monkeypatch.setattr(configure_cmd, "change_assignments",
                        lambda installed, data: ["target.credentials.secret_arn=null"])
    with pytest.raises(ConfigError) as refused:
        configure(path, "\n" * 13)
    # The 2026-12-07 output review (CFG-SET-1): nothing was written, and the problem by its key.
    assert refused.value.what == "the answers would make the configuration invalid; nothing was written"
    assert (refused.value.why or "").startswith("target.credentials: ")
    assert refused.value.action == "run it again with other answers"
    assert [c.text for c in refused.value.commands] == [_again(path)]
    # Each problem a ✗ row on the default screen (the why is the full rendering's).
    assert refused.value.rows[0].startswith("✗ target.credentials: ")      # type: ignore[attr-defined]
    assert not (etc / "config.d").exists()


def test_installed_one_that_does_not_load_is_refused_with_dfr_config(etc: Path) -> None:
    path = etc / "config.yaml"
    path.write_text("source: {}\n")
    path.chmod(0o640)
    with pytest.raises(ConfigError) as refused:
        configure(path, "\n" * 12)
    # Line 1 the state (no command's name, no path); the problems and why they must load first are
    # the why, the record's (CONF-3); the next: label one short phrase.
    assert refused.value.what == "the configuration does not load"
    assert refused.value.why and "required value is missing" in refused.value.why
    assert refused.value.why.endswith("\n" + configure_cmd.INSTALLED_WHY)
    assert refused.value.action == "see every problem and where it is"
    assert [c.text for c in refused.value.commands] == [_again(path, "config")]
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert configure_cmd.ConfigTarget(Path(HOST_CONFIG)).view().text == "dfr config"
    screen = format_error(refused.value).splitlines()
    assert screen[:3] == ["error: the configuration does not load", "",
                          "next: [host] see every problem and where it is:"]
    # The program with the file wraps (between the copy markers): dfr config for this file.
    assert screen[4].startswith(f"    {BINARY} ") and "load first" not in "\n".join(screen)
    assert rendered_problems("\n".join(screen), strict_width=True) == []


# --------------------------------------------------------------------------- R-01: a taken-down fallback

def _torn_down(monkeypatch: pytest.MonkeyPatch, answer: Any, *, facts: bool = True) -> list[bool]:
    """A teardown recorded for the service's file (its kept facts standing), and bare dfr's
    teardown answer stubbed (its Kinesis read is AWS's)."""
    asked: list[bool] = []
    monkeypatch.setattr(host_state, "kept_facts_stand", lambda state, config_path=None: facts)
    monkeypatch.setattr(host_state, "current_teardown", lambda state, config_path=None: None)

    def host_answer(path: Path, *, service: bool, teardown: bool = False) -> Any:
        asked.append(teardown)
        return answer, {"state directory": "teardown.json (host part 2026-12-18 03:21 UTC)"}

    monkeypatch.setattr(configure_cmd, "host_answer", host_answer)
    return asked


def _next_answer(state: str, *, note: Optional[str] = None, commands: tuple[Command, ...] = (),
                 look: Optional[str] = None, headline: str = "", blocks: tuple[str, ...] = (),
                 short: tuple[str, ...] = ()) -> next_cmd.Next:
    """Bare dfr's teardown answer as next_cmd builds it (Next.look a string, the ✗ rows blocks)."""
    return next_cmd.Next(state, headline, note=note, commands=commands, look=look, blocks=blocks, short=short)


def test_on_a_taken_down_fallback_configure_refuses_before_the_first_question(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """R-01 (the 2026-12-18 live test): the taken-down fallback's values are never asked again as
    the installed ones (G03-configure-edit-mode-taken-down): refused, exit 2, nothing asked or
    written; its files moved away (never deleted), then configure for a new fallback."""
    _installed(etc, extra={"target": {"host": CLONE}})
    (etc / "config.d").mkdir()
    before = service_file.read_bytes()
    asked = _torn_down(monkeypatch, _next_answer("taken_down", headline=next_cmd.TAKEN_DOWN,
                                                 note=host_state.NEW_FALLBACK_NOTE,
                                                 commands=host_state.move_away_commands(service_file)))
    stdin = Terminal("\n" * 13)
    record: list[str] = []
    code, screen, err = configure(service_file, "", stdin=stdin, record=record)
    assert code == ExitCode.CONFIG_ERROR and err == "" and stdin.tell() == 0
    assert _screen(screen, etc) == (
        "refused: this host's fallback is taken down\n"
        "\n"
        "next: [host] for a new fallback, move its files away and configure again:\n"
        f"{copy_marker(5, indent=2)}\n"
        f"    E={ETC}\n"
        "    D=$E/taken-down-$(date -u +%Y%m%d-%H%M) &&\n"
        '    sudo mkdir "$D" &&\n'
        '    sudo mv $E/config.yaml $E/config.d "$D"/ &&\n'
        "    dfr configure\n"
        f"{copy_marker(None, indent=2)}\n")
    # Canonical 1: the label and the block are bare dfr's own, from the one shared function.
    assert f"next: [host] {host_state.NEW_FALLBACK_NOTE}:" in screen.splitlines()
    assert screen.splitlines()[4:9] == ["    " + line for line in host_state.move_away_block(service_file)]
    assert asked == [True]                                     # bare dfr's teardown rows only
    # The record: what decided it (bare dfr's reads), and that config.yaml was not written since.
    assert "  state directory: teardown.json (host part 2026-12-18 03:21 UTC)\n" in record[0]
    assert "  configuration: config.yaml not written since the teardown\n" in record[0]
    assert service_file.read_bytes() == before and sorted(p.name for p in (etc / "config.d").iterdir()) == []
    assert rendered_problems(screen, strict_width=True) == []
    # The commands, run, move the files away and keep them.
    script = "\n".join(line.strip() for line in screen.splitlines()[4:9]).replace("sudo ", "").replace(
        "dfr configure", "true")
    done = subprocess.run(["bash", "-euc", script], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
    moved = [p for p in etc.iterdir() if p.name.startswith("taken-down-")]
    assert len(moved) == 1 and sorted(p.name for p in moved[0].iterdir()) == ["config.d", "config.yaml"]


def test_a_taken_down_answer_without_its_commands_gives_the_move_away_block(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Bare dfr's note and commands are configure's; without them, the same shared block. No
    config.d: the mv names config.yaml alone, so that it cannot fail before dfr configure."""
    _installed(etc, extra={"target": {"host": CLONE}})
    _torn_down(monkeypatch, _next_answer("taken_down", headline=next_cmd.TAKEN_DOWN))
    code, screen, _ = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR
    assert screen.startswith("refused: this host's fallback is taken down\n\n"
                             f"next: [host] {host_state.NEW_FALLBACK_NOTE}:\n")
    assert '    sudo mv $E/config.yaml "$D"/ &&\n' in screen


def test_a_leftover_that_needs_a_person_is_a_row_without_its_citation(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The DSQL canary the host part did not drop: bare dfr's ! row (Next.look, a string), its
    citation taken off, and bare dfr's next: (read what to do with it), not the move-away block."""
    _installed(etc, extra={"target": {"host": CLONE}})
    _torn_down(monkeypatch, _next_answer("taken_down", headline=next_cmd.TAKEN_DOWN,
                                         look=f"{next_cmd.CANARY_LEFT} (runbook, Leftovers after a teardown)",
                                         note=next_cmd.CANARY_NOTE, commands=(next_cmd.CANARY_HELP,)))
    code, screen, _ = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("refused: this host's fallback is taken down\n"
                      "  ! the host part did not drop the DSQL canary\n"
                      "\n"
                      "next: [host] read what to do with the DSQL canary:\n"
                      "    dfr help m\n")
    assert rendered_problems(screen, strict_width=True) == []


def test_between_the_teardown_s_two_parts_configure_gives_the_aws_part(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G03-configure-refused-between-parts: the host part done, the AWS part not: refused, the
    admin shell's step next (bare dfr's own)."""
    _installed(etc, extra={"target": {"host": CLONE}})
    aws = Command("cd ~/dfr-setup && ./dfr-run teardown", where="admin shell")
    _torn_down(monkeypatch, _next_answer("teardown_aws_next", note=next_cmd.AWS_PART_NOTE, commands=(aws,),
                                         headline=next_cmd.AWS_PART_STATE), facts=False)
    monkeypatch.setattr(host_state, "current_teardown",
                        lambda state, config_path=None: SimpleNamespace(host_done_at="2026-12-18T03:21:00Z"))
    monkeypatch.setattr(host_state, "configured_again", lambda path, at: None)
    code, screen, err = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR and err == ""
    assert screen == ("refused: the AWS part of the teardown is not done\n"
                      "\n"
                      "next: [admin shell] delete the AWS resources:\n"
                      "    cd ~/dfr-setup && ./dfr-run teardown\n")
    # Configured again after the teardown's host part: a new configuration, asked as usual.
    monkeypatch.setattr(host_state, "configured_again", lambda path, at: "2026-12-18T04:00:00Z")
    _decided(monkeypatch, "see how it is doing:", dfr("status"))
    code, screen, _ = configure(service_file, "\n" * 13)
    assert code == 0 and screen.startswith("nothing to do: every answer is the installed value\n")


def test_a_teardown_stopped_halfway_is_finished_first(etc: Path, service_file: Path,
                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    _installed(etc, extra={"target": {"host": CLONE}})
    _torn_down(monkeypatch, _next_answer("teardown_unfinished", commands=(dfr("teardown"),)))
    code, screen, _ = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("refused: a teardown stopped halfway on this host\n"
                      "\n"
                      "next: [host] finish the teardown on this host:\n"
                      "    dfr teardown\n")


# Bare dfr's own decider (next_cmd.teardown_answer) over a real teardown.json, its reads stubbed as
# in test_next_step.World: the Kinesis read is the only one these rows make.
STREAM_GONE = next_cmd.KinesisRead("missing", "dfr-cdc does not exist")
STREAM_ACTIVE = next_cmd.KinesisRead("ok", "dfr-cdc ACTIVE, retention 168h")


def _real_teardown(etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch, kinesis: next_cmd.KinesisRead,
                   *, canary: Optional[str] = None, stream: Optional[str] = None) -> next_cmd.Probes:
    """The service's configuration written the day before a host part done an hour ago (its
    teardown.json, of this configuration unless ``stream`` names another Kinesis stream), and
    configure_cmd.host_answer back to bare dfr's decider with these reads."""
    from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_RECORD, TeardownRecord, record_json
    from dsql_fallback_replicator.config.loader import load_config

    from .conftest import KINESIS_ARN

    _installed(etc, extra={"target": {"host": CLONE}})
    done = datetime.now(timezone.utc) - timedelta(hours=1)
    os.utime(service_file, ((done - timedelta(days=1)).timestamp(),) * 2)
    state = etc / "state"
    state.mkdir(exist_ok=True)
    record = TeardownRecord(host_done_at=done, by="jdoe", rolled_back=False, delete_clone=False,
                            clone="app-fallback", original="app", region="ap-northeast-2",
                            kinesis_stream_arn=stream or KINESIS_ARN, cdc_stream_id=None, instance_id=INSTANCE,
                            role=None, canary=canary)
    (state / TEARDOWN_RECORD).write_text(json.dumps(record_json(record)))

    def unread(*args: Any) -> Any:
        raise AssertionError("the teardown rows read only the Kinesis stream")

    probes = next_cmd.Probes(load=lambda path: load_config(path, environ={}), unit=lambda: None,
                             state_dir=lambda: state, activity=lambda: activity.Settings(path=str(etc / "activity.log")),
                             kinesis=lambda region, arn: kinesis, cdc=unread, target=unread,
                             sentinel=lambda cfg, directory: False, place=lambda cfg: (INSTANCE, "ap-northeast-2"),
                             env_file=lambda: etc / "env")
    monkeypatch.setattr(configure_cmd, "host_answer", REAL_HOST_ANSWER)
    monkeypatch.setattr(next_cmd, "default_probes", lambda: probes)
    return probes


def _bare_dfr(service_file: Path, probes: next_cmd.Probes) -> str:
    out = io.StringIO()
    next_cmd.run_next(config_path=str(service_file), service=True, out=out, probes=probes)
    return out.getvalue()


def _fits_the_log(record: str) -> list[str]:
    """The record's lines past 76 cells that are more than one word (dfr logs --activity --output
    prints each as it is)."""
    return [line for line in record.splitlines() if len(line) > configure_cmd.WIDTH and len(line.split()) > 1]


def test_a_canary_left_on_a_taken_down_host_is_bare_dfr_s_screen_with_configure_s_lead(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G03-configure-edit-mode-taken-down with the DSQL canary left (teardown.json canary failed,
    the Kinesis stream gone): line 1 configure's, the ! row and next: bare dfr's own (read what to
    do with the canary), exit 2, nothing asked; the record within the log's width."""
    probes = _real_teardown(etc, service_file, monkeypatch, STREAM_GONE, canary="failed")
    stdin = Terminal("\n" * 13)
    record: list[str] = []
    code, screen, err = configure(service_file, "", stdin=stdin, record=record)
    assert code == ExitCode.CONFIG_ERROR and err == "" and stdin.tell() == 0
    assert screen == ("refused: this host's fallback is taken down\n"
                      "  ! the host part did not drop the DSQL canary\n"
                      "\n"
                      "next: [host] read what to do with the DSQL canary:\n"
                      "    dfr help m\n")
    assert screen.splitlines()[1:] == _bare_dfr(service_file, probes).splitlines()[1:]
    assert "  Kinesis stream: dfr-cdc does not exist\n" in record[0]
    assert "  configuration: config.yaml not written since the teardown\n" in record[0]
    assert _fits_the_log(record[0]) == []
    assert not (etc / "config.d").exists()


def test_a_configuration_changed_since_the_host_part_is_set_back_first(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G03-configure-refused-between-parts with a teardown record of another Kinesis stream: bare
    dfr's ✗ row and its precondition (once it is set back), as bare dfr shows them; the AWS part
    would refuse this configuration."""
    from .conftest import KINESIS_ARN

    probes = _real_teardown(etc, service_file, monkeypatch, STREAM_ACTIVE, stream=KINESIS_ARN + "-earlier")
    code, screen, _ = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR
    lines = screen.splitlines()
    assert lines[0] == "refused: the AWS part of the teardown is not done"
    assert lines[1].startswith("  ✗ ") and lines[2] == ""
    assert lines[3:] == ["next: [admin shell] once it is set back, delete the AWS resources:",
                         "    cd ~/dfr-setup && ./dfr-run teardown"]
    assert lines[1:] == _bare_dfr(service_file, probes).splitlines()[1:]
    assert rendered_problems(screen, strict_width=True) == []


def test_a_canary_not_dropped_between_the_parts_is_dropped_first(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The host part did not drop the DSQL canary and the stream is ACTIVE: bare dfr's state and
    its step (the host part again, while the host has access), never the AWS part."""
    probes = _real_teardown(etc, service_file, monkeypatch, STREAM_ACTIVE, canary="unchecked")
    code, screen, _ = configure(service_file, "", stdin=Terminal(""))
    assert code == ExitCode.CONFIG_ERROR
    assert screen == ("refused: the DSQL canary is not dropped (DSQL did not answer)\n"
                      "\n"
                      "next: [host] drop the DSQL canary while this host still has access:\n"
                      "    dfr teardown\n")
    assert screen.splitlines()[1:] == _bare_dfr(service_file, probes).splitlines()[1:]
    assert "./dfr-run teardown" not in screen


def test_an_edit_s_record_fits_the_log(etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr logs --activity -n 1 --output prints the record's lines as they are: an edit's (the clone's
    drop-in's kept values, the answers, the change, bare dfr's reads) fit 76 cells, but a value of
    one word (a host, an ARN), as the first install's do."""
    _installed(etc, extra={"target": {"host": CLONE}})
    _drop_in(etc / "config.d", "50-clone.yaml", CLONE_HEADER + f"target:\n  host: {CLONE}\n"
             "baseline:\n  cutover_at: '2026-11-20T05:00:00Z'\n")
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n")
    long = f"{service_file} + {etc}/config.d/50-clone.yaml, {etc}/config.d/90-local.yaml"
    _decided(monkeypatch, "restart replication to apply it:", dfr("start"),
             reads={"configuration": long, "unit": "active since 03:05 UTC; config.d/90-local.yaml changed since"})
    record: list[str] = []
    # engine, region, account, cluster, stream (the target kept), database, password source, secret,
    # schemas, SNS topic
    code, screen, _ = configure(service_file, "\n" * 8 + "app,billing\n\n", record=record)
    assert code == 0 and screen.startswith("done: mapping.include_schemas is now [app, billing]\n")
    kept = record[0]
    assert "the changed answers go into config.d/90-local.yaml\n" in kept
    assert f"  target.host (set by dfr setup clone)\n    {CLONE}\n" in kept
    assert "next chosen from:\n  configuration: " in kept
    assert _fits_the_log(kept) == []
    # An answer that would pass the record's width after its question is on its own line.
    assert "\n  (Enter)\n" in kept


def test_a_first_install_over_an_operator_drop_in_that_makes_it_invalid_names_that_file(
        etc: Path, service_file: Path) -> None:
    """The answers with config.d/20-site.yaml over them do not validate: refused with the error's
    skeleton (exit 2), one ✗ row, the file's edit as the one command (paste-safe, alone), nothing
    written."""
    _drop_in(etc / "config.d", "20-site.yaml", "concurrency:\n  workers: 0\n")
    with pytest.raises(ConfigError) as refused:
        configure(service_file, MYSQL_SECRET)
    error = refused.value
    assert error.exit_code == ExitCode.CONFIG_ERROR
    assert error.what == "config.d/20-site.yaml makes the configuration invalid"
    assert [c.text for c in error.commands] == [f"sudoedit {etc}/config.d/20-site.yaml"]
    assert problems(error.commands) == []
    screen = _screen(format_error(error), etc)
    lines = screen.splitlines()
    assert lines[0] == "error: config.d/20-site.yaml makes the configuration invalid"
    assert [line for line in lines if line.startswith("  ✗ ")] == [lines[1]]
    assert lines[1].startswith("  ✗ concurrency.workers: ")
    assert f"next: [host] change it, then configure again:\n    sudoedit {ETC}/config.d/20-site.yaml" in screen
    assert "config invalid" not in screen and "dfr configure --example" not in screen
    assert rendered_problems(screen, strict_width=True) == []
    assert "nothing was written" in (error.why or "")
    assert not service_file.exists() and not (etc / "env").exists()
    assert sorted(p.name for p in (etc / "config.d").iterdir()) == ["20-site.yaml"]


def test_without_a_teardown_record_bare_dfr_is_not_asked_before_the_questions(
        etc: Path, service_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """R-01 reads bare dfr's teardown rows (a Kinesis read) only when a teardown record or the kept
    facts stand for the file: an ordinary edit asks its questions straight away."""
    _installed(etc, extra={"target": {"host": CLONE}})
    asked = _decided(monkeypatch, "see how it is doing:", dfr("status"))
    code, _, err = configure(service_file, "\n" * 13)
    assert code == 0 and err.startswith(configure_cmd.INTRO_EDIT + "\n")
    assert asked == [(service_file, False)]


def test_ctrl_c_at_a_question_writes_nothing_and_offers_configure_again(etc: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    """G03-configure-ctrl-c: nothing is written before the last answer; main's screen says so and
    gives dfr configure again (its words for a write command stopped before it went on)."""
    from dsql_fallback_replicator.cli import prompt
    from dsql_fallback_replicator.cli.main import interrupted_text, parse_args

    class Stopped(Terminal):
        def readline(self, *args: Any) -> str:
            if self.tell() >= len(self.getvalue()) - 1:
                raise KeyboardInterrupt
            return super().readline(*args)

    prompt.reset()
    with pytest.raises(KeyboardInterrupt):
        configure(etc / "config.yaml", "", stdin=Stopped(MYSQL_SECRET.rsplit("\n", 3)[0] + "\n\n"))
    assert not prompt.went_on and not (etc / "config.yaml").exists() and not (etc / "env").exists()
    monkeypatch.setattr(activity, "words", ("configure",))          # main's, once the words are parsed
    # After the question's ^C: a line of its own.
    assert interrupted_text(parse_args(["configure"]), "write", terminal=True) == (
        "\ncancelled (Ctrl-C): nothing changed\n"
        "\n"
        "next: [host] to go ahead after all, run it again:\n"
        "    dfr configure")
    prompt.reset()
