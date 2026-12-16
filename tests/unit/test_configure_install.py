# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr configure installs the configuration itself (S16, §6): it shows the file, asks, and never
writes over one; with one installed, the changed answers go into <stem>.d/90-local.yaml, shown and
asked like dfr config set's, and config.yaml stays as it is."""

from __future__ import annotations

import copy
import io
import os
import re
import shutil
import stat
import subprocess
import tempfile
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator import activity, envfile, host_state
from dsql_fallback_replicator.cli import config_cmd, configure_cmd
from dsql_fallback_replicator.cli.output import copy_marker
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.envfile import parse
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.runnable import BINARY, HOST_CONFIG, admin_shell_setup

from .conftest import _MINIMAL
from .runnable_checks import problems, rendered_problems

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


def _again(path: Path, words: str = "configure") -> str:
    """The program with the file, as a refusal names it for a file other than the service's."""
    return f"{BINARY} {path} {words}"


def _screen(text: str, etc: Path) -> str:
    return text.replace(str(etc), ETC)


# How configure's question ends, wrapped or not: "..., or no to stop: ".
ASKED = "to stop: "
# The first install's question, for a file named config.yaml.
QUESTION = "Type yes to write config.yaml (nothing changes in AWS), or no to stop: "


def _typed(screen: str) -> str:
    """The screen as the terminal shows it: the word typed, and its Enter, after the question."""
    return screen.replace(ASKED, f"{ASKED}yes\n")


def between_markers(block: list[str]) -> list[str]:
    """``block`` (lines at indent 4) as a screen prints it to be copied: from 2 lines on, between
    the copy markers at indent 2 (R-A of the 2026-12-08 output batch)."""
    return [copy_marker(len(block), indent=2), *block, copy_marker(None, indent=2)] if len(block) > 1 else block


def stopped(path: Path) -> str:
    """The stop's last lines for a file other than the service's: the program with the file asks
    every question again ("configure asks" was no command: the review of 2026-12-08). The
    command wraps to 2 lines, one block to copy."""
    from dsql_fallback_replicator.runnable import wrap_command

    command = "".join(f"{line}\n" for line in between_markers(wrap_command(f"{BINARY} {path} configure")))
    return f"stopped: nothing was written; to ask every question again:\n{command}"


def configure(target: Path, answers: str, *, word: str = "yes\n", typed: Optional[Typed] = None,
              environ: Optional[dict[str, str]] = None, gate: Optional[str] = "ask", mysql: bool = True,
              out: Optional[Any] = None, wrapper: bool = False) -> tuple[int, str, str]:
    """dfr configure for ``target`` in a fake terminal; ``word``: the answer to its question."""
    screen = out if out is not None else Terminal()
    err = io.StringIO()
    environ = {"DFR_ENV_FILE": str(target.parent / "env"), **(environ or {})}
    code = configure_cmd.run_configure(
        screen, stdin=Terminal(answers), err=err, place=PLACE, instance_id=INSTANCE,
        target=configure_cmd.ConfigTarget(target, wrapper), environ=environ,
        gate=Gate(gate, Terminal(word), screen) if gate else Gate("go"), getpass=typed or Typed(),
        has_mysql=lambda env: mysql)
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


# --------------------------------------------------------------------------- the first install (§6.2)

def test_the_first_install_shows_the_file_asks_then_installs_it_with_the_password(etc: Path) -> None:
    target = etc / "config.yaml"
    typed = Typed(PASSWORD, PASSWORD)
    code, screen, err = configure(target, POSTGRES_ENV, typed=typed)
    assert code == 0
    assert err.startswith("Answers in [brackets] are the defaults: press Enter to take them.\n")
    assert typed.prompts == ["Password for DFR_TARGET_PASSWORD (not shown; Enter: set it later): ", "Again: "]
    # The questions end with one blank line before the preview (re-test Q-21): the terminal echoes
    # the last answer's Enter, the stub getpass writes nothing.
    assert err.endswith(": \n")
    from dsql_fallback_replicator.cli.password_cmd import owner_text

    text = _screen(screen, etc)
    preview, _, after = text.partition(QUESTION)
    assert preview == (
        f"dfr 0.1.0 configure: {ETC}/config.yaml\n"
        f"dfr configure would write {ETC}/config.yaml (a new\n"
        f"file; owner {configure_cmd._user()}, mode 0640):\n"
        "  target.engine                    aurora-postgresql\n"
        "  target.host\n"
        f"    {CLONE}\n"
        "  target.clone_of                  app\n"
        "  target.database                  postgres\n"
        "  target.credentials.username      postgres\n"
        "  target.credentials.password_env  DFR_TARGET_PASSWORD\n"
        f"  source.cluster_id                {CLUSTER}\n"
        "  source.kinesis_stream_arn\n"
        "    arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc\n"
        "  source.database_role             admin\n"
        "  mapping.include_schemas          [app]\n"
        "  observability.sns_topic_arn      (none: nobody is told)\n"
        f"  DFR_TARGET_PASSWORD              in {ETC}/env,\n"         # X12: each case worded
        "                                   a new variable\n"
        "\n")                                # one blank line before the question (V2-04)
    assert " ".join(after.split()).startswith(
        f"✓ configuration written: {ETC}/config.yaml "
        f"✓ password written: DFR_TARGET_PASSWORD in {ETC}/env ({owner_text(etc / 'env')}) ")
    assert f"\n  ({owner_text(etc / 'env')})\n\nnext: " in after                   # CONF-2: the verdict's hang
    # V2-12: the verdict on one line; the owner and mode are the preview's (" (a new file; owner …"),
    # and that nothing changes in AWS the question's.
    assert after.startswith(f"✓ configuration written: {ETC}/config.yaml\n✓ password written: ")
    # CONF-1: admin credentials, in 2 lines (V2-10 c); the block's last line asks first.
    assert ("\n\nnext: [admin shell] create the AWS resources, with admin AWS credentials, on\n"
            "your PC or in CloudShell (getting started, Create the AWS resources):\n") in after
    assert "paste this block" not in after
    block = admin_shell_setup(INSTANCE, "ap-northeast-2", "prepare", str(target))
    # The bootstrap block is one block to copy, between the copy markers (R-A).
    shown = configure_cmd._indented(block)
    assert shown[0].startswith("    ")             # at the commands' indent: the markers at 2
    assert after.endswith("".join(f"{line}\n" for line in between_markers(shown)).replace(str(etc), ETC))
    assert rendered_problems(_typed(screen), strict_width=True) == []
    # What was installed: the answers, 0640, loaded as run would read it; the password in the env file.
    assert stat.S_IMODE(target.stat().st_mode) == 0o640
    data = yaml.safe_load(target.read_text())
    assert data["target"]["credentials"] == {"username": "postgres", "password_env": "DFR_TARGET_PASSWORD"}
    assert parse((etc / "env").read_text()) == {"DFR_TARGET_PASSWORD": PASSWORD}
    assert PASSWORD not in screen + err
    assert activity._notes == [f"wrote {target}", f"set DFR_TARGET_PASSWORD in {etc / 'env'}"]
    assert not [p for p in etc.iterdir() if p.name.endswith(".dfr-new")]


def test_a_preview_line_that_does_not_fit_puts_the_value_alone_on_the_next(etc: Path) -> None:
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="no\n")
    assert code == 0
    lines = screen.replace(ASKED, f"{ASKED}no\n").splitlines()
    index = lines.index("  target.credentials.secret_arn")
    assert lines[index + 1] == f"    {SECRET}"
    assert all(len(line) <= 76 or len(line.split()) == 1 for line in lines)
    assert "  policy.fractional_seconds      round" in lines


def test_enter_at_the_question_asks_again_and_the_end_of_input_writes_nothing(etc: Path) -> None:
    """An empty line is not taken for no (one slip would lose every answer): asked again."""
    typed = Typed(PASSWORD, PASSWORD)
    code, screen, _ = configure(etc / "config.yaml", POSTGRES_ENV, word="\n", typed=typed)
    assert code == 0 and screen.count("Type yes to write config.yaml") == 2
    assert f"{QUESTION}  expected yes or no\n{QUESTION}" in screen
    assert screen.endswith(f"{ASKED}\n{stopped(etc / 'config.yaml')}")
    assert not (etc / "config.yaml").exists() and not (etc / "env").exists()


def test_a_wrong_answer_is_asked_again_and_yes_then_writes(etc: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """y from habit, a typo: refused, the rest of a paste dropped, asked again; yes writes."""
    dropped: list[object] = []
    real = configure_cmd.drop_pending_input
    monkeypatch.setattr(configure_cmd, "drop_pending_input", lambda stdin: (dropped.append(stdin), real(stdin)))
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="y\nyse\nyes\n")
    assert code == 0 and screen.count("  expected yes or no\n") == 2 and len(dropped) == 2
    assert screen.count("Type yes to write config.yaml") == 3
    assert "written: " in screen and (etc / "config.yaml").exists()
    assert rendered_problems(_typed(screen), strict_width=True) == []


def test_no_at_the_question_writes_nothing_and_asks_no_more(etc: Path) -> None:
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="no\nyes\n")
    assert code == 0 and screen.count("Type yes to write config.yaml") == 1
    # CONF-5: the answers are lost, and the next run asks them all again.
    assert screen.endswith(f"{ASKED}{stopped(etc / 'config.yaml')}")
    assert "expected" not in screen
    assert not (etc / "config.yaml").exists()


def test_without_a_terminal_question_it_previews_and_exits_2(etc: Path) -> None:
    """DFR_NO_PROMPT=1 in a terminal: the preview only (S5), exit 2, nothing installed."""
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, gate="preview")
    assert code == ExitCode.CONFIG_ERROR
    assert "dry run: nothing changed; dfr configure would write" in " ".join(screen.split())
    assert "--yes" not in screen and "confirmed" not in screen and not (etc / "config.yaml").exists()
    # configure has no --yes: the next: names the command to run where it may ask.
    # The wrapped command is one block of 2 lines to copy (R-A), with one blank line before next:.
    assert screen.endswith(f"\n\nnext: it asks in a terminal where DFR_NO_PROMPT is not 1:\n"
                           f"{copy_marker(2, indent=2)}\n"
                           f"    {BINARY} \\\n      {etc / 'config.yaml'} configure\n"
                           f"{copy_marker(None, indent=2)}\n")
    assert rendered_problems(screen, strict_width=True) == []
    path = _installed(etc, "installed.yaml", extra={"target": {"host": CLONE}})
    code, screen, _ = configure(path, "\n" * 11 + "billing\n\n", gate="preview")
    assert code == ExitCode.CONFIG_ERROR and "dry run: nothing changed; dfr configure would change" in screen
    assert "confirmed" not in screen and not (etc / "installed.d").exists()


def test_as_root_it_installs_root_dfr_0640(etc: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Through the wrapper (as root): owner root, group dfr, mode 0640, given to the descriptor."""
    chowned: list[tuple[int, int, int]] = []
    monkeypatch.setattr(configure_cmd, "_is_root", lambda: True)
    monkeypatch.setattr(envfile, "service_owner", lambda: (0, 4242))
    monkeypatch.setattr(os, "fchown", lambda fd, uid, gid: chowned.append((fd, uid, gid)))
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, environ={"SUDO_USER": "ssm-user"}, wrapper=True)
    assert code == 0
    assert "(a new file; owner root, group dfr, mode 0640):" in " ".join(screen.split())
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
    """The no-clobber link: a file written by someone else while the question waited stays."""
    target = etc / "config.yaml"

    class Meanwhile(Terminal):
        def readline(self, *args: Any) -> str:
            target.write_text("someone else's\n")
            return "yes\n"

    screen = Terminal()
    with pytest.raises(ReplicatorError, match="nothing was written") as refused:
        configure_cmd.run_configure(screen, stdin=Terminal(MYSQL_SECRET), err=io.StringIO(), place=PLACE,
                                    target=configure_cmd.ConfigTarget(target),
                                    environ={"DFR_ENV_FILE": str(etc / "env")},
                                    gate=Gate("ask", Meanwhile(), screen), has_mysql=lambda env: True)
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


def _refused(target: Path, *, service: bool = False) -> tuple[ConfigError, str, Terminal]:
    """dfr configure for ``target`` refused before its questions: the error, its screen (the
    service's directory named) and the input it did not read."""
    from dsql_fallback_replicator.cli.output import format_error

    stdin = Terminal(MYSQL_SECRET)
    err = io.StringIO()
    with pytest.raises(ConfigError) as refused:
        configure_cmd.run_configure(Terminal(), stdin=stdin, err=err, place=PLACE, instance_id=INSTANCE,
                                    target=configure_cmd.ConfigTarget(target), environ={},
                                    gate=Gate("ask", Terminal("yes\n"), Terminal()), has_mysql=lambda env: True)
    assert err.getvalue() == ""                          # not even "Answers in [brackets] ..."
    return refused.value, _screen(format_error(refused.value), target.parent), stdin


@pytest.fixture
def service_file(etc: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``etc``'s config.yaml as the service's file (its commands as on the host: sudo, dfr configure)."""
    from dsql_fallback_replicator.config import layers

    path = etc / "config.yaml"
    monkeypatch.setattr(configure_cmd, "HOST_CONFIG", str(path))
    monkeypatch.setattr(layers, "HOST_CONFIG", str(path))
    return path


def test_a_leftover_clone_drop_in_without_config_yaml_refuses_before_the_interview(etc: Path,
                                                                                   service_file: Path) -> None:
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE)
    error, screen, stdin = _refused(service_file)
    assert error.exit_code == ExitCode.CONFIG_ERROR
    # Its words say what the files are, not whose fallback they were (A-S6 of batch A's review):
    # the other way puts back a config.yaml moved by mistake, its config.d with it.
    assert screen == (
        "error: configure cannot write yet: config.d holds values dfr wrote before\n"
        "  why: this file applies over a new config.yaml:\n"
        "       50-clone.yaml (written by dfr setup clone on 2026-11-20 05:02 UTC)\n"
        "         sets target.host and baseline.cutover_at\n"
        "\n"
        "  next: move that file aside, then configure again:\n"
        f"{copy_marker(4, indent=2)}\n"
        f"    D={ETC}/set-aside-$(date -u +%Y%m%d-%H%M)\n"
        '    sudo mkdir "$D"\n'
        f'    sudo mv {ETC}/config.d/50-clone.yaml "$D"/\n'
        "    dfr configure\n"
        f"{copy_marker(None, indent=2)}\n"
        f"  next: or, if {ETC}/config.yaml was moved or\n"
        "        deleted by mistake, put it back: config.d goes with it")
    assert [c.text for c in error.commands][-1] == "dfr configure"        # it asks: the last line
    assert stdin.tell() == 0                                               # nothing was asked
    assert not service_file.exists() and not (etc / "env").exists()
    assert (etc / "config.d" / "50-clone.yaml").read_text() == EARLIER_CLONE
    assert problems(error.commands) == []
    assert rendered_problems(screen, strict_width=True) == []


def test_a_leftover_90_local_by_dfr_config_set_refuses_too(etc: Path, service_file: Path) -> None:
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n"
             "mapping:\n  include_schemas: [app, billing]\npolicy:\n  lag_threshold_seconds: 30\n"
             "  lag_window_seconds: 120\nobservability: {}\n")
    error, screen, stdin = _refused(service_file)
    # Up to 4 keys named, a list (or an empty mapping) one key; more counted.
    assert ("  why: this file applies over a new config.yaml:\n"
            "       90-local.yaml (written by dfr config set on 2026-11-20 05:02 UTC)\n"
            "         sets concurrency.workers, mapping.include_schemas,\n"
            "         policy.lag_threshold_seconds and 2 more\n") in screen
    assert stdin.tell() == 0 and not service_file.exists()
    assert rendered_problems(screen, strict_width=True) == []


def test_every_leftover_drop_in_of_the_tool_is_a_row(etc: Path, service_file: Path) -> None:
    _drop_in(etc / "config.d", "20-site.yaml", "policy:\n  lag_threshold_seconds: 30\n")
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE)
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n")
    error, screen, _ = _refused(service_file)
    why = error.why.splitlines()
    assert why[0] == "these files apply over a new config.yaml:"
    assert [line.split(" ", 1)[0] for line in why[1:]] == ["50-clone.yaml", "90-local.yaml"]   # the operator's stays
    # Only the tool's files move (UX-3 of batch A's review): the operator's 20-site.yaml keeps
    # applying, and the next preview lists it under "stays and applies over it".
    assert error.action == "move those 2 files aside, then configure again"
    assert [c.text for c in error.commands][2] == (
        f'sudo mv {etc}/config.d/50-clone.yaml {etc}/config.d/90-local.yaml "$D"/')
    assert "20-site.yaml" not in " ".join(c.text for c in error.commands)
    assert rendered_problems(screen, strict_width=True) == []


def test_the_moves_printed_leave_the_operator_s_drop_in_applying(etc: Path) -> None:
    """The refusal's commands, run (the date's directory as it makes it): the tool's files are in
    the new directory, the operator's stays, and configure then goes on to its questions, the
    preview listing the operator's file over the new one."""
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
    code, screen, _ = configure(target, MYSQL_SECRET, word="no\n")
    assert code == 0 and "rehearsal.d stays and applies over it:\n  · 10-site.yaml" in screen


def test_a_rehearsal_s_leftover_drop_in_gets_no_sudo(etc: Path) -> None:
    target = etc / "rehearsal.yaml"
    _drop_in(etc / "rehearsal.d", "90-local.yaml", LOCAL_HEADER + "concurrency:\n  workers: 3\n")
    error, screen, stdin = _refused(target)
    assert [c.text for c in error.commands] == [
        f"D={etc}/set-aside-$(date -u +%Y%m%d-%H%M)", 'mkdir "$D"', f'mv {etc}/rehearsal.d/90-local.yaml "$D"/',
        _again(target)]
    assert "error: configure cannot write yet: rehearsal.d holds values dfr wrote before\n" in screen
    assert "  next: move that file aside, then configure again:\n" in screen
    assert f"  next: or, if {ETC}/rehearsal.yaml was moved or\n        deleted by mistake, put it back:" in screen
    assert "sudo" not in screen and stdin.tell() == 0 and not target.exists()
    assert problems(error.commands) == [] and rendered_problems(screen, strict_width=True) == []


def test_a_tool_drop_in_that_sets_nothing_does_not_refuse(etc: Path) -> None:
    _drop_in(etc / "config.d", "90-local.yaml", LOCAL_HEADER)
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="no\n")
    assert code == 0 and "config.d stays and applies over it:" in screen
    assert ("config.d stays and applies over it:\n"
            "  · 90-local.yaml (written by dfr config set on 2026-11-20 05:02 UTC)\n"
            "    sets nothing\n\n") in screen


def test_an_operator_drop_in_is_listed_under_stays_and_comes_after_it(etc: Path) -> None:
    from datetime import datetime, timezone

    changed = datetime(2026, 11, 2, 8, 14, tzinfo=timezone.utc).timestamp()
    _drop_in(etc / "config.d", "10-site.yaml", "concurrency:\n  workers: 3\n", changed=changed)
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET)
    assert code == 0
    preview = _screen(screen, etc).partition(QUESTION)[0]
    assert preview.endswith(
        "  observability.sns_topic_arn    (none: nobody is told)\n"
        "\n"
        "config.d stays and applies over it:\n"
        "  · 10-site.yaml (not written by dfr; changed on 2026-11-02 08:14 UTC)\n"
        "    sets concurrency.workers\n"
        "\n")
    assert (etc / "config.yaml").exists()                 # written: the operator's file stays
    assert rendered_problems(_typed(screen), strict_width=True) == []


def test_a_50_clone_yaml_without_the_header_is_the_operator_s(etc: Path) -> None:
    _drop_in(etc / "config.d", "50-clone.yaml", EARLIER_CLONE.removeprefix(CLONE_HEADER))
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, word="no\n")
    assert code == 0 and "config.d stays and applies over it:" in screen
    assert "  · 50-clone.yaml (not written by dfr; changed " in screen


def test_on_mysql_without_the_client_a_note_names_its_install(etc: Path) -> None:
    code, screen, _ = configure(etc / "config.yaml", MYSQL_SECRET, mysql=False)
    assert code == 0
    after = screen.split(ASKED, 1)[1]
    lines = after.splitlines()
    from dsql_fallback_replicator.cli.password_cmd import owner_text

    assert lines[0] == "✓ configuration written: " + str(etc / "config.yaml")          # one line (V2-12)
    assert owner_text(etc / "config.yaml") not in after
    assert lines[1] == "  · mysql  dfr shell target uses the mysql client, which is not installed"
    assert lines[3] == "    sudo dnf install -y mariadb1011"
    assert lines.index("    sudo dnf install -y mariadb1011") < next(i for i, line in enumerate(lines)
                                                                    if line.startswith("next:"))
    assert "mariadb1011" not in configure(etc / "other.yaml", MYSQL_SECRET, mysql=True)[1]


def test_enter_at_the_password_names_the_command_that_sets_it_later(etc: Path) -> None:
    code, screen, _ = configure(etc / "config.yaml", POSTGRES_ENV, typed=Typed(""))
    assert code == 0 and not (etc / "env").exists()
    assert (f"  DFR_TARGET_PASSWORD              in {ETC}/env,\n"
            "                                   not set yet (Enter)\n") in _screen(screen, etc)
    assert "    dfr config set-password DFR_TARGET_PASSWORD\n" in screen
    assert rendered_problems(_typed(screen), strict_width=True) == []


# --------------------------------------------------------------------------- where it writes, stdout (§6.1)

@pytest.mark.parametrize("service", [True, False])
def test_stdout_a_pipe_is_refused_and_nothing_is_asked(etc: Path, service: bool) -> None:
    """The refusal names the command for the file it was given: dfr configure for the service's,
    the program with FILE for a rehearsal's (never the service's by mistake)."""
    path = Path(HOST_CONFIG) if service else etc / "config.yaml"
    read, write = os.pipe()
    stdin = Terminal(MYSQL_SECRET)
    with os.fdopen(read) as _, os.fdopen(write, "w") as out:
        with pytest.raises(ConfigError, match="dfr configure asks in a terminal: run it without a pipe") as refused:
            configure_cmd.run_configure(out, stdin=stdin, err=io.StringIO(),
                                        target=configure_cmd.ConfigTarget(path), environ={})
    assert refused.value.exit_code == ExitCode.CONFIG_ERROR
    assert [c.text for c in refused.value.commands] == ["dfr configure" if service else _again(path)]
    assert problems(refused.value.commands) == []
    assert stdin.tell() == 0 and not (etc / "config.yaml").exists()


def test_standard_input_not_a_terminal_is_refused_with_the_command_for_the_file(etc: Path) -> None:
    with pytest.raises(ConfigError, match="needs a terminal") as refused:
        configure_cmd.run_configure(Terminal(), stdin=io.StringIO(MYSQL_SECRET), err=io.StringIO(),
                                    target=configure_cmd.ConfigTarget(etc / "rehearsal.yaml"), environ={})
    assert refused.value.commands[0].text == _again(etc / "rehearsal.yaml")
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
    """§6.3's screen: the change and the env line, shown and asked; config.yaml is never rewritten."""
    path = _installed(etc, extra={"target": {"host": CLONE}})
    before = path.read_bytes()
    # engine, region, account, cluster, stream, the choice (1), original, clone, database, password
    # source (2), user, variable, schemas, SNS topic
    answers = "\n" * 9 + "2\n\n\napp,billing\n\n"
    code, screen, err = configure(path, answers, typed=Typed(PASSWORD, PASSWORD))
    assert code == 0
    assert "A configuration is installed (" in err and "config.d/90-local.yaml (config.yaml stays as it is)" in \
        " ".join(err.split())
    text = _screen(screen, etc)
    preview, _, after = text.partition("Type yes to write them (nothing changes in AWS), or no to stop: ")
    assert preview.startswith(f"dfr 0.1.0 configure: {ETC}/config.yaml\n"
                              "dfr configure would change config.d/90-local.yaml (config.yaml stays as it\n"
                              "is) and the env file:\n")
    assert preview.count("  mapping.include_schemas          [] (default) → [app, billing]\n") == 1
    assert (f"  DFR_TARGET_PASSWORD              in {ETC}/env,\n"
            "                                   a new variable\n") in preview
    assert after.startswith("changed in config.d/90-local.yaml (a new file):\n")
    assert f"password written: DFR_TARGET_PASSWORD in {ETC}/env (" in " ".join(after.split())
    # The undo wraps to 3 lines: one block to copy, between the copy markers (R-A).
    assert f"to undo the configuration change:\n{copy_marker(3, indent=2)}\n    dfr config set " in after
    undo = after.split("to undo the configuration change:\n", 1)[1].splitlines()
    assert undo[4] == copy_marker(None, indent=2) and undo[5] == ""
    assert after.endswith("next: replication uses it when it starts, on the cut over day; to see what\n"
                          "the checks say now:\n    dfr check\n")
    assert rendered_problems(_typed(screen), strict_width=True) == []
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
    code, screen, _ = configure(path, answers)
    assert code == 0
    assert (etc / "rehearsal.d" / "90-local.yaml").exists() and not (etc / "config.d").exists()
    assert "changed in rehearsal.d/90-local.yaml (a new file):" in screen


def test_installed_the_question_counts_the_changes_not_their_lines(etc: Path) -> None:
    """One change whose values take lines of their own is still "it"; the password is one more."""
    path = _installed(etc, extra={"target": {"host": CLONE}})
    other = SECRET.replace("AbC123", "XyZ789")
    # engine, region, account, cluster, stream, the choice (1), original, clone, database, password
    # source, secret
    answers = "\n" * 9 + f"1\n{other}\n\n\n"
    code, screen, _ = configure(path, answers, word="\n")
    assert code == 0 and "  target.credentials.secret_arn\n    before:" in screen
    assert "Type yes to write it (nothing changes in AWS), or no to stop:   expected yes or no\n" in screen
    assert screen.endswith(f"{ASKED}\n{stopped(etc / 'config.yaml')}")


def test_installed_nothing_to_change_asks_nothing(etc: Path) -> None:
    path = _installed(etc, extra={"target": {"host": CLONE}})
    screen = Terminal()
    code, _, err = configure(path, "\n" * 13, out=screen)
    assert code == 0 and screen.getvalue() == "nothing to change: every answer is the installed value\n"
    assert err.endswith(": \n")                      # one blank line after the last answer (re-test Q-21)
    assert not (etc / "config.d").exists()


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
    assert code == 0 and screen.getvalue() == "nothing to change: every answer is the installed value\n"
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


def test_installed_enter_at_the_question_writes_nothing(etc: Path) -> None:
    path = _installed(etc, extra={"target": {"host": CLONE}})
    code, screen, _ = configure(path, "\n" * 11 + "billing\n\n", word="\n")
    assert code == 0 and screen.endswith(stopped(path))
    assert not (etc / "config.d").exists()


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
    assert not (etc / "config.d").exists()


def test_installed_one_that_does_not_load_is_refused_with_dfr_config(etc: Path) -> None:
    path = etc / "config.yaml"
    path.write_text("source: {}\n")
    path.chmod(0o640)
    with pytest.raises(ConfigError) as refused:
        configure(path, "\n" * 12)
    # CONF-3: the path once, the problems in why, and why they must load first.
    assert refused.value.what == f"dfr configure cannot start: {path} does not load"
    assert refused.value.why and "required value is missing" in refused.value.why
    assert refused.value.action == ("see every problem and where it is (configure asks with the installed values, "
                                    "so they must load first)")
    assert [c.text for c in refused.value.commands] == [_again(path, "config")]
    assert configure_cmd.ConfigTarget(Path(HOST_CONFIG)).view().text == "dfr config"
