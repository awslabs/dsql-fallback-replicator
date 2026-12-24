# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""dfr config set-password NAME: the password typed twice in a terminal, into the env file (§7.3).

It says first what it would change; the password typed twice is the confirmation, and Enter at
the first question changes nothing. It never takes one from an argument or a pipe. The next step
follows the unit's phase (S29): dfr start once replication has started.
"""

from __future__ import annotations

import io
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity
from dsql_fallback_replicator.cli import password_cmd
from dsql_fallback_replicator.envfile import parse
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.systemd import UnitState

from .runnable_checks import rendered_problems

CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
REAL_LOAD = password_cmd._load
SHORT = Path("env")
SECRET = "s3cr$t `pw` \"quoted\" \\ end"
PROMPT = "Password for DFR_TARGET_PASSWORD (not shown; Enter: change nothing): "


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


def unit(active: str, enabled: str = "enabled") -> UnitState:
    return UnitState(load="loaded", active=active, sub="running" if active == "active" else "dead",
                     result="success", exit_code=None, main_pid=41234 if active == "active" else None, restarts=0,
                     since=None, exited_at=None, enabled=enabled)


@pytest.fixture(autouse=True)
def quiet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)          # SHORT names the env file in tmp_path, so that the screens fit 76
    monkeypatch.setattr(activity, "current", activity.Settings(str(tmp_path / "activity.log"), False))
    monkeypatch.setattr(activity, "_notes", [])
    cfg = SimpleNamespace(target=SimpleNamespace(credentials=SimpleNamespace(password_env="DFR_TARGET_PASSWORD"),
                                                 admin_credentials=None))
    monkeypatch.setattr(password_cmd, "_load", lambda path: cfg)


def set_password(env: Path, typed: Typed, *, state: Optional[UnitState] = None, name: str = "DFR_TARGET_PASSWORD",
                 stdin: Optional[io.StringIO] = None) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = password_cmd.run_password_set(name, config_path=CONFIG, env_path=str(env), out=out, err=err,
                                         stdin=stdin if stdin is not None else Terminal(), getpass=typed,
                                         read_unit=lambda: state)
    return code, out.getvalue(), err.getvalue()


# CFG-SET-3 (the 2026-12-07 output review), in the words of the 2026-12-18 redesign
# (G02-running-config-changed, G03-configure-edit-change-written): what to do, tagged; dfr start's
# own screen says what it checks.
@pytest.mark.parametrize(("state", "follow"), [
    (unit("active"), ["next: [host] restart replication to apply it:", "    dfr start"]),
    (unit("inactive"), ["next: [host] start replication to apply it:", "    dfr start"]),
    (unit("inactive", enabled="disabled"), ["next: replication uses it when it starts, on the cut over day"]),
    (None, ["next: replication uses it when it starts, on the cut over day"]),
], ids=["active", "stopped", "never", "no-systemd"])
def test_the_password_is_written_and_next_follows_the_phase(state: Optional[UnitState], follow: list[str],
                                                            tmp_path: Path) -> None:
    """§7.3's screen: what it would change, the two questions, what was written, next (S29)."""
    env = SHORT
    env.write_text("# the service's variables\nOTHER='kept'\nDFR_TARGET_PASSWORD='old'\n")
    env.chmod(0o640)
    typed = Typed(SECRET, SECRET)
    code, screen, err = set_password(env, typed, state=state)
    assert code == ExitCode.OK
    assert typed.prompts == [PROMPT, "Again: "]
    assert parse(env.read_text()) == {"OTHER": "kept", "DFR_TARGET_PASSWORD": SECRET}
    assert env.read_text().startswith("# the service's variables\n")
    assert screen.splitlines() == [
        f"would change {env}: DFR_TARGET_PASSWORD (the replicator's password_env; it",
        "replaces the one there)",
        "",                                             # one blank line before the question (V2-04)
        f"password written: DFR_TARGET_PASSWORD in {env}", f"({password_cmd._owner(env)})",       # X12
        "", *follow]                                    # one blank line before next: (R-D)
    assert password_cmd._owner(env).endswith(" 0640")
    assert SECRET not in screen + err and "pw" not in " ".join(activity._notes)
    assert activity._notes == [f"set DFR_TARGET_PASSWORD in {env}"]
    assert rendered_problems(screen, strict_width=True) == []


def test_a_mismatch_is_asked_again(tmp_path: Path) -> None:
    env = tmp_path / "env"
    typed = Typed("one", "two", "right", "right")
    code, screen, err = set_password(env, typed, state=None)
    assert code == 0
    assert err == "the two answers differ: type it again\n"
    assert parse(env.read_text()) == {"DFR_TARGET_PASSWORD": "right"}
    assert len(typed.prompts) == 4
    assert " ".join(screen.split()).startswith(f"would change {env}: DFR_TARGET_PASSWORD (the replicator's "
                                               "password_env; a new variable there)")


def test_enter_at_the_first_question_changes_nothing(tmp_path: Path) -> None:
    """§7.3: an empty first answer: nothing changed, exit 0, the second question not asked."""
    env = SHORT
    env.write_text("DFR_TARGET_PASSWORD='old'\n")
    env.chmod(0o640)
    typed = Typed("")
    code, screen, _ = set_password(env, typed, state=unit("active"))
    assert code == 0 and typed.prompts == [PROMPT]
    assert screen.splitlines()[-1] == password_cmd.NOTHING_TYPED == "nothing changed: no password was typed"
    assert parse(env.read_text()) == {"DFR_TARGET_PASSWORD": "old"} and activity._notes == []


def test_three_failed_attempts_write_nothing(tmp_path: Path) -> None:
    env = tmp_path / "env"
    with pytest.raises(ReplicatorError) as refused:
        set_password(env, Typed("a", "b", "c", "d", "e", "f"))
    assert "no password was set" in refused.value.what and refused.value.why == "nothing was written"
    assert not env.exists()


def test_without_a_terminal_it_refuses(tmp_path: Path) -> None:
    env = tmp_path / "env"
    typed = Typed(SECRET, SECRET)
    with pytest.raises(ConfigError) as refused:
        set_password(env, typed, stdin=io.StringIO(SECRET + "\n"))
    assert refused.value.what == ("config set-password reads the password from a terminal: it never takes one "
                                  "from an argument or a pipe")
    assert [c.text for c in refused.value.commands] == ["dfr config set-password DFR_TARGET_PASSWORD"]
    assert typed.prompts == [] and not env.exists()


def test_a_name_that_is_not_a_variable_is_refused(tmp_path: Path) -> None:
    for name in ("1PW", "DFR__TARGET__HOST", "a-b"):
        with pytest.raises(ConfigError, match="cannot hold a password"):
            set_password(tmp_path / "env", Typed("x", "x"), name=name)


def test_a_name_the_configuration_does_not_use_needs_a_look(tmp_path: Path) -> None:
    env = SHORT
    code, screen, _ = set_password(env, Typed("pw", "pw"), state=unit("active"), name="DFR_OTHER_PASSWORD")
    assert code == 0
    lines = screen.splitlines()
    assert lines[:3] == [f"would change {env}: DFR_OTHER_PASSWORD (not a password_env of the",
                         "configuration; a new variable there)", ""]
    assert lines[3:5] == [f"password written: DFR_OTHER_PASSWORD in {env}", f"({password_cmd._owner(env)})"]
    # The item's code ([password_unused]) is --verbose's since the 2026-12-18 redesign: the
    # default screen has the row, its remedy and one next:.
    assert lines[5:12] == ["  ! configuration  the configuration does not read DFR_OTHER_PASSWORD (its",
                           "                   password_env: DFR_TARGET_PASSWORD)",
                           "                   → to have the replicator use it:",
                           "    dfr config set target.credentials.password_env=DFR_OTHER_PASSWORD",
                           "",
                           "next: [host] restart replication to apply it:",
                           "    dfr start"]
    assert "[password_unused]" not in screen
    assert rendered_problems(screen, strict_width=True) == []


def test_the_admin_users_variable_is_one_the_configuration_uses(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = SimpleNamespace(target=SimpleNamespace(credentials=SimpleNamespace(password_env="DFR_TARGET_PASSWORD"),
                                                 admin_credentials=SimpleNamespace(password_env="DFR_ADMIN_PASSWORD")))
    monkeypatch.setattr(password_cmd, "_load", lambda path: cfg)
    _, screen, _ = set_password(tmp_path / "env", Typed("pw", "pw"), name="DFR_ADMIN_PASSWORD")
    assert "!" not in screen and "DFR_ADMIN_PASSWORD (the admin user's password_env;" in " ".join(screen.split())


def test_a_configuration_that_does_not_load_still_takes_the_password(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(password_cmd, "_load", lambda path: None)
    code, screen, _ = set_password(tmp_path / "env", Typed("pw", "pw"), name="DFR_OTHER_PASSWORD")
    assert code == 0 and "!" not in screen
    assert "(whose it is cannot be told: the configuration does not load; a new variable there)" in \
        " ".join(screen.split())


def test_the_loader_is_best_effort(tmp_path: Path) -> None:
    """A configuration that does not load is no reason to refuse the password: None, never an error."""
    assert REAL_LOAD(str(tmp_path / "missing.yaml")) is None


def test_ctrl_d_at_the_question_writes_nothing_and_is_no_bug(tmp_path: Path) -> None:
    env = tmp_path / "env"

    def ended(prompt: str = "", stream: Any = None) -> str:
        raise EOFError

    with pytest.raises(ReplicatorError) as stopped:
        set_password(env, ended)  # type: ignore[arg-type]
    assert stopped.value.what == "no password was set for DFR_TARGET_PASSWORD: the input ended"
    assert stopped.value.kind != "internal" and not env.exists()


def test_an_env_file_it_cannot_write_is_refused_before_the_question(tmp_path: Path) -> None:
    typed = Typed("pw", "pw")
    with pytest.raises(ConfigError) as refused:
        set_password(tmp_path / "missing-directory" / "env", typed)
    assert refused.value.what.startswith("cannot write the environment file ")
    assert refused.value.what.endswith(": the directory is not there")
    assert [c.text for c in refused.value.commands] == ["dfr config set-password DFR_TARGET_PASSWORD"]
    assert typed.prompts == []


def test_through_the_command_line_the_wrappers_env_file_gets_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                              capsys: pytest.CaptureFixture[str]) -> None:
    """dfr config set-password NAME (and its old name, dfr password set): the env file the wrapper
    names (DFR_ENV_FILE), one activity line with what was set (never the value), and nothing read
    from a pipe."""
    import sys

    from dsql_fallback_replicator.cli.main import main

    env = tmp_path / "env"
    monkeypatch.setenv("DFR_ENV_FILE", str(env))
    monkeypatch.setenv("SUDO_USER", "ssm-user")
    monkeypatch.setattr(password_cmd.run_password_set, "__kwdefaults__",
                        {**password_cmd.run_password_set.__kwdefaults__, "getpass": Typed(SECRET, SECRET),
                         "read_unit": lambda: unit("active")})
    monkeypatch.setattr(sys, "stdin", Terminal())
    assert main([CONFIG, "config", "set-password", "DFR_TARGET_PASSWORD"]) == ExitCode.OK
    out, _ = capsys.readouterr()
    assert f"password written: DFR_TARGET_PASSWORD in {env} (" in " ".join(out.split())   # a long path wraps
    assert out.endswith("    dfr start\n")
    assert parse(env.read_text()) == {"DFR_TARGET_PASSWORD": SECRET}
    lines = (tmp_path / "activity.log").read_text().splitlines()
    assert len(lines) == 1 and "  ssm-user  config set-password DFR_TARGET_PASSWORD  → exit 0 · " in lines[0]
    assert lines[0].endswith(f" · set DFR_TARGET_PASSWORD in {env}") and "s3cr" not in lines[0]
    # A pipe: refused, and nothing is written.
    env.unlink()
    monkeypatch.setattr(sys, "stdin", io.StringIO(SECRET + "\n"))
    assert main([CONFIG, "config", "set-password", "DFR_TARGET_PASSWORD"]) == ExitCode.CONFIG_ERROR
    assert "reads the password from a terminal" in capsys.readouterr().err and not env.exists()
    # The old name still works, with one line naming the new one.
    monkeypatch.setattr(password_cmd.run_password_set, "__kwdefaults__",
                        {**password_cmd.run_password_set.__kwdefaults__, "getpass": Typed(SECRET, SECRET),
                         "read_unit": lambda: unit("active")})
    monkeypatch.setattr(sys, "stdin", Terminal())
    assert main([CONFIG, "password", "set", "DFR_TARGET_PASSWORD"]) == ExitCode.OK
    assert "note: dfr password set is now dfr config set-password" in capsys.readouterr().err


# --------------------------------------------------------------------------- a rehearsal's file (D-SAFE-1)


def service_file(tmp_path: Path, variable: str = "DFR_TARGET_PASSWORD", *, loads: bool = True) -> Path:
    """The service's config.yaml, whose account for the replicator reads ``variable``;
    ``loads=False``: a file that does not load (its variable still named in it)."""
    import copy

    import yaml

    from .conftest import _MINIMAL

    data = copy.deepcopy(_MINIMAL)
    data["target"]["credentials"] = {"username": "dfr_app", "password_env": variable}
    if not loads:
        data["target"]["port"] = "not a port"
    path = tmp_path / "service" / "config.yaml"
    path.parent.mkdir()
    path.write_text(yaml.safe_dump(data, sort_keys=False))
    return path


def for_rehearsal(env: Path, typed: Typed, service: Path, name: str = "DFR_TARGET_PASSWORD") -> tuple[int, str]:
    out = io.StringIO()
    code = password_cmd.run_password_set(name, config_path=str(service.with_name("rehearsal.yaml")),
                                         env_path=str(env), out=out, err=io.StringIO(), stdin=Terminal(),
                                         getpass=typed, read_unit=lambda: None, service=str(service))
    return code, out.getvalue()


@pytest.mark.parametrize("loads", [True, False], ids=["loads", "does-not-load"])
def test_a_rehearsal_s_file_never_writes_the_service_s_variable(tmp_path: Path, loads: bool) -> None:
    """The two files read one environment file: written for the rehearsal, the service's variable
    would be the password the service logs in with at its next start. Refused before anything is
    asked, with the way to a variable of the rehearsal's own."""
    from dsql_fallback_replicator.cli.output import format_error

    service, env, typed = service_file(tmp_path, loads=loads), SHORT, Typed("pw", "pw")
    with pytest.raises(ConfigError) as refused:
        for_rehearsal(env, typed, service)
    assert typed.prompts == [] and not env.exists()
    error = refused.value
    assert error.what == (f"DFR_TARGET_PASSWORD is the service's password variable too: written for "
                          f"{service.with_name('rehearsal.yaml')}, it would change the password the service logs "
                          "in with")
    whose = "the replicator's" if loads else "a password"
    assert error.why == f"{service} reads it ({whose} password_env), from the same environment file"
    assert [c.text for c in error.commands] == [
        "dfr config set target.credentials.password_env=DFR_TARGET_PASSWORD_REHEARSAL",
        "dfr config set-password DFR_TARGET_PASSWORD_REHEARSAL"]
    assert rendered_problems(format_error(error), tolerate=()) == []


def test_a_rehearsal_s_own_variable_is_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = SimpleNamespace(target=SimpleNamespace(
        credentials=SimpleNamespace(password_env="DFR_TARGET_PASSWORD_REHEARSAL"), admin_credentials=None))
    monkeypatch.setattr(password_cmd, "_load", lambda path: cfg)
    service, env = service_file(tmp_path), SHORT
    code, screen = for_rehearsal(env, Typed("pw", "pw"), service, name="DFR_TARGET_PASSWORD_REHEARSAL")
    assert code == 0, screen
    assert parse(env.read_text()) == {"DFR_TARGET_PASSWORD_REHEARSAL": "pw"}


def test_the_service_s_own_file_writes_its_variable(tmp_path: Path) -> None:
    """The check is for another file only: the service's own set-password is as it was."""
    service, env = service_file(tmp_path), SHORT
    out = io.StringIO()
    code = password_cmd.run_password_set("DFR_TARGET_PASSWORD", config_path=str(service), env_path=str(env),
                                         out=out, err=io.StringIO(), stdin=Terminal(), getpass=Typed("pw", "pw"),
                                         read_unit=lambda: None, service=str(service))
    assert code == 0 and parse(env.read_text()) == {"DFR_TARGET_PASSWORD": "pw"}
    assert password_cmd.service_reads("DFR_TARGET_PASSWORD", str(service)) == "the replicator's"
    assert password_cmd.service_reads("DFR_TARGET_PASSWORD_REHEARSAL", str(service)) is None
    assert password_cmd.service_reads("DFR_TARGET_PASSWORD", str(tmp_path / "missing.yaml")) is None
