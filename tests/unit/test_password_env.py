# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""password_env on a production host: the password lives in the service's environment file
(/etc/dsql-fallback-replicator/env, root:dfr 0640), which systemd gives run and the dfr wrapper
gives every other command (DFR_ENV_FILE), and it never reaches any output."""

from __future__ import annotations

import copy
import io
import logging
import os
import sys
import types
from pathlib import Path
from typing import Any

import mysql.connector
import psycopg
import pytest
import yaml

from dsql_fallback_replicator import envfile
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import Checklist, format_error
from dsql_fallback_replicator.cli.status_cmd import run_status
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import CredentialsConfig, ReplicatorConfig, TargetConfig
from dsql_fallback_replicator.envfile import DEFAULT_ENV_FILE, ENV_FILE_ENV, EnvFileSyntax, parse
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import StatusExitCode
from dsql_fallback_replicator.logs import JsonFormatter
from dsql_fallback_replicator.redact import redact
from dsql_fallback_replicator.target import connect
from dsql_fallback_replicator.target.credentials import WRAPPER_READS, CredentialResolver, put_it_in

from .conftest import _MINIMAL
from .test_init_frozen import FakeDb, Target, init  # noqa: F401 - init: the init harness fixture
from .test_init_frozen import config as frozen_config

# Recognizable, with what a shell would read differently: $, a space, ;, both quotes.
PASSWORD = "Wombat-7$q;z 'x\"y"
# The same in the environment file: double quotes, \ before " and $ (systemd's rules).
PASSWORD_LINE = 'DFR_TEST_RUN_PASSWORD="Wombat-7\\$q;z \'x\\"y"'
VAR = "DFR_TEST_RUN_PASSWORD"
HOST = "app.cluster-c1a2b3.ap-northeast-2.rds.amazonaws.com"


def _absent(*texts: Any) -> None:
    """No part of PASSWORD: a mask that stops at its ; or space leaves the rest (password=***;z 'x"y)."""
    joined = "\n".join(str(t) for t in texts if t)
    for part in (PASSWORD, "Wombat", "7$q", "q;z", ";z '", "'x", 'x"y', 'x\\"y'):
        assert part not in joined, joined


def _shown(err: ReplicatorError) -> str:
    """Everything an operator sees of an error, as main() prints it (--verbose: with its detail)."""
    return redact(format_error(err, verbose=True))


def _config(credentials: dict[str, Any], **target: Any) -> dict[str, Any]:
    data = copy.deepcopy(_MINIMAL)
    data["target"]["credentials"] = credentials
    data["target"].update(target)
    return data


@pytest.fixture
def default_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The unit's file, here: not on this host until a test writes it."""
    path = tmp_path / "etc-env"
    monkeypatch.setattr(envfile, "DEFAULT_ENV_FILE", str(path))
    return path


# --------------------------------------------------------------------------- the file, read as systemd does


@pytest.mark.parametrize(("text", "expected"), [
    ("A=b\n", {"A": "b"}),
    ("A=b", {"A": "b"}),                                            # no newline at the end
    ("A='p a$s;w\"o\\rd'\n", {"A": "p a$s;w\"o\\rd"}),              # single quotes: as written
    ('A="a\\"b\\\\c\\$d\\`e\\x"\n', {"A": 'a"b\\c$d`e\\x'}),         # double: \ before " \ $ `, kept before others
    (PASSWORD_LINE + "\n", {VAR: PASSWORD}),
    ("A=  b c  \n", {"A": "b c"}),                                  # unquoted: outer whitespace goes
    ("A=b\\ \n", {"A": "b "}),                                      # an escaped space stays
    ("A=x\\y\n", {"A": "xy"}),                                      # unquoted: \ keeps the next character
    ("  A =b\n", {"A": "b"}),
    ("A=\n", {"A": ""}),
    ("A='x'y\n", {"A": "xy"}),
    ("A=b # not a comment\n", {"A": "b # not a comment"}),
    ("# comment\n; comment\n\nA=1\nA=2\n", {"A": "2"}),             # the last one counts
    ("A=b\r\nB=c\r\n", {"A": "b", "B": "c"}),
    ("# a \\ inside a comment\nA=1\n", {"A": "1"}),
    ("", {}),
])
def test_the_file_is_read_with_systemds_rules(text: str, expected: dict[str, str]) -> None:
    assert parse(text) == expected


@pytest.mark.parametrize(("text", "line", "problem"), [
    ("export A=Wombat-7\n", 1, "not a variable name"),
    ("A=1\nDFR-PW=Wombat-7\n", 2, "not a variable name"),
    ("1A=Wombat-7\n", 1, "not a variable name"),
    ("A=1\n\nWombat-7\n", 3, "not NAME=value"),                    # a password pasted alone
    ("A=1\nB='Wombat-7\nC=2\n", 2, "runs onto the next line"),      # the closing quote forgotten
    ("A=1\nB='Wombat-7\n", 2, "a quote is not closed"),
    ("B='Wombat-7", 1, "a quote is not closed"),
    ("B=Wombat-7\\\nq;z\n", 1, "runs onto the next line"),
    ("# comment \\\nA=Wombat-7\n", 1, "comment ends with a backslash"),
    ("A=Wombat-7\0q;z\n", 1, "NUL"),
])
def test_what_systemd_reads_differently_is_refused_by_line(text: str, line: int, problem: str) -> None:
    with pytest.raises(EnvFileSyntax) as caught:
        parse(text)
    assert caught.value.line == line and problem in str(caught.value)
    _absent(str(caught.value))


def _env_file(tmp_path: Path, text: str, mode: int = 0o640) -> Path:
    path = tmp_path / "env"
    path.write_text(text)
    path.chmod(mode)
    return path


def test_the_file_named_by_the_wrapper_is_loaded_over_the_environment(tmp_path: Path) -> None:
    path = _env_file(tmp_path, f"# passwords\n{PASSWORD_LINE}\nDFR_STATE_DIR=/srv/state\n")
    environ = {ENV_FILE_ENV: str(path), "DFR_STATE_DIR": "/var/lib/dsql-fallback-replicator", "HOME": "/h"}
    assert envfile.load(environ) == path
    # As EnvironmentFile= over Environment=: the file's value wins, so the commands see what run sees.
    assert environ == {ENV_FILE_ENV: str(path), VAR: PASSWORD, "DFR_STATE_DIR": "/srv/state", "HOME": "/h"}


def test_no_file_named_or_none_there_changes_nothing(tmp_path: Path) -> None:
    environ = {"HOME": "/h"}
    assert envfile.load(environ) is None and environ == {"HOME": "/h"}
    environ = {ENV_FILE_ENV: str(tmp_path / "env")}       # the unit's "-": a host without the file works
    assert envfile.load(environ) is None and environ == {ENV_FILE_ENV: str(tmp_path / "env")}
    assert envfile.env_file_path({}) == DEFAULT_ENV_FILE


@pytest.mark.parametrize(("text", "mode", "what", "why"), [
    (f"{PASSWORD_LINE}\n", 0o644, "open to every user", "mode 0644"),
    (f"{PASSWORD_LINE}\n", 0o606, "open to every user", "mode 0606"),
    (f"A=1\nexport {PASSWORD_LINE}\n", 0o640, "cannot be read as systemd reads it", "line 2"),
    (f"A=1\n{PASSWORD}\n", 0o600, "cannot be read as systemd reads it", "line 2"),
])
def test_a_file_the_commands_refuse_is_never_shown(tmp_path: Path, text: str, mode: int, what: str,
                                                    why: str) -> None:
    environ = {ENV_FILE_ENV: str(_env_file(tmp_path, text, mode))}
    with pytest.raises(ConfigError) as caught:
        envfile.load(environ)
    assert what in caught.value.what and why in (caught.value.why or "")
    assert VAR not in environ
    _absent(caught.value.what, caught.value.why, caught.value.action)


def test_a_file_that_is_not_utf8_or_not_a_file(tmp_path: Path) -> None:
    path = tmp_path / "env"
    path.write_bytes(b"A=\xff\xfe" + PASSWORD.encode())
    path.chmod(0o640)
    with pytest.raises(ConfigError, match="is not UTF-8") as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    # What the unit's leading - does with a file systemd cannot load: none of its variables.
    assert "systemd then skips the whole file" in (caught.value.why or "")
    _absent(_shown(caught.value))
    with pytest.raises(ConfigError, match="is not a regular file"):
        envfile.load({ENV_FILE_ENV: str(tmp_path)})


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads any file")
def test_a_file_the_service_user_cannot_read_says_how_to_fix_it(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    path = _env_file(tmp_path, f"{PASSWORD_LINE}\n", 0o000)
    monkeypatch.setattr(envfile, "_user", lambda: "dfr")
    with pytest.raises(ConfigError) as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    assert "cannot read the environment file" in caught.value.what
    assert caught.value.action == "give the file owner root, group dfr and mode 0640"
    assert [c.text for c in caught.value.commands] == [f"sudo chown root:dfr {path}", f"sudo chmod 0640 {path}"]
    _absent(_shown(caught.value))


def test_a_file_read_by_someone_else_than_the_service_user_names_who_runs(tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    """A dfr alias broken across two lines ran its second half as ssm-user: the file and its mode
    were right, and the advice to fix them sent the operator the wrong way."""
    path = _env_file(tmp_path, f"{PASSWORD_LINE}\n", 0o000)
    monkeypatch.setattr(envfile, "_user", lambda: "ssm-user")
    with pytest.raises(ConfigError) as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    action = caught.value.action or ""
    assert action.startswith("this command runs as ssm-user, not as the service user dfr") and "chmod" not in action
    assert "`" not in action and [c.text for c in caught.value.commands] == ["type dfr"]


def test_a_file_others_could_read_or_change_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """root:dfr 0640 is the only shape: group-writable, another owner, or a group the user running
    the command is not in would let other accounts read the passwords or change the service's
    environment."""
    path = _env_file(tmp_path, f"{PASSWORD_LINE}\n", 0o660)

    def fix(error: ConfigError) -> bool:
        return error.action == "give it owner root, group dfr and mode 0640" and [c.text for c in error.commands] == [
            f"sudo chown root:dfr {path}", f"sudo chmod 0640 {path}"]

    with pytest.raises(ConfigError, match="can be changed by its group") as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    assert fix(caught.value)
    path.chmod(0o640)
    owner = path.stat().st_uid
    monkeypatch.setattr(os, "geteuid", lambda: owner + 4242)        # the file is someone else's
    with pytest.raises(ConfigError, match=f"belongs to another user \\(uid {owner}\\)") as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    assert fix(caught.value)
    monkeypatch.setattr(os, "geteuid", lambda: owner)
    group = path.stat().st_gid
    monkeypatch.setattr(os, "getegid", lambda: group + 4242)        # a group this user is not in
    monkeypatch.setattr(os, "getgroups", lambda: [group + 4242])
    with pytest.raises(ConfigError, match="is readable by group") as caught:
        envfile.load({ENV_FILE_ENV: str(path)})
    assert "not in that group" in (caught.value.why or "") and fix(caught.value)
    path.chmod(0o600)                                               # no group bits: the group does not matter
    environ = {ENV_FILE_ENV: str(path)}
    assert envfile.load(environ) == path and environ[VAR] == PASSWORD


# --------------------------------------------------------------------------- the variable is missing


def _missing(environ: dict[str, str], value: Any = None) -> ConfigError:
    creds = CredentialsConfig(username="dfr_run", password_env=VAR)
    if value is not None:
        environ = {**environ, VAR: value}
    with pytest.raises(ConfigError) as caught:
        CredentialResolver(environ=environ).resolve(creds, host=HOST, port=5432, region="ap-northeast-2")
    return caught.value


def test_an_unset_variable_says_which_and_where_to_set_it(default_file: Path) -> None:
    """In a shell of a host without the file (or a checkout): the file, the alias, or a shell
    variable that is never typed on a command line."""
    err = _missing({})
    assert err.what == f"environment variable {VAR} is not set"
    assert err.why == f"the password of database user dfr_run comes from {VAR} (password_env)"
    action = err.action or ""
    # dfr config set-password writes the file (asked twice, not shown): never a password on a command line.
    assert action.startswith(f"put it in {default_file} (asked twice, not shown), then run the command again "
                             "through the dfr wrapper, which reads that file")
    # Not "export VAR=..." (the shell history): read -s keeps it off the command line.
    assert action.endswith("outside the host, export it in this shell instead (read -rs keeps it off the "
                           "command line)")
    assert [c.text for c in err.commands] == [f"dfr config set-password {VAR}"] and "dfr password" not in action
    assert _shown(err).count(VAR) >= 3          # redact leaves the name alone


def test_an_empty_variable_is_not_a_password(default_file: Path) -> None:
    """An empty value used to be sent as the password: the target answered with an authentication
    failure, which names no variable."""
    err = _missing({}, "")
    assert err.what == f"environment variable {VAR} is empty"
    assert err.why == f"the password of database user dfr_run comes from {VAR} (password_env)"


def test_the_wrappers_file_is_named_when_it_does_not_set_the_variable(tmp_path: Path) -> None:
    path = _env_file(tmp_path, "OTHER=1\n")
    for environ, said in (({ENV_FILE_ENV: str(path)}, f"{path} ({ENV_FILE_ENV}) does not set it"),
                          ({ENV_FILE_ENV: str(tmp_path / "gone")}, f"{tmp_path / 'gone'} ({ENV_FILE_ENV}) does not "
                                                                    "exist")):
        err = _missing(environ)
        assert said in (err.why or "")
        # next:'s label on one line (the 2026-12-18 skeleton): the file when the label fits, else
        # the variable that names it; how the file is written and read is the why's last line.
        assert err.action == put_it_in(environ[ENV_FILE_ENV])
        assert (err.why or "").splitlines()[-1] == WRAPPER_READS == (
            "dfr config set-password asks for it twice and does not show it; commands through the dfr wrapper "
            "read the file each time, the service when it starts")
        screen = format_error(err).splitlines()
        assert screen[2] == f"next: [host] {err.action}:" and len(screen[2]) <= 76
        # set-password's own next: says how run reads it (dfr start, or nothing yet).
        assert [c.text for c in err.commands] == [f"dfr config set-password {VAR}"]
    # The installed file is named on next:'s line; a path too long for it gives way to the variable.
    assert put_it_in(DEFAULT_ENV_FILE) == f"put it in {DEFAULT_ENV_FILE}"
    assert put_it_in("/" + "x" * 60 + "/env") == f"put it in the file {ENV_FILE_ENV} names"


def test_a_shell_whose_alias_does_not_name_the_file_is_told_so(default_file: Path) -> None:
    """A host installed before the alias named the file: the variable is in it, the command did not
    read it."""
    default_file.write_text(f"{PASSWORD_LINE}\n")
    err = _missing({"HOME": "/home/ec2-user"})
    assert (err.why or "").endswith(f"; this command did not read {default_file} ({ENV_FILE_ENV} is not set)")
    action = err.action or ""
    assert action.startswith(f"run the command through the dfr wrapper, which sets {ENV_FILE_ENV}={default_file}; "
                             "an alias defined before this version does not: if this shows one, remove it from the "
                             "shell's startup file")
    assert "read -rs" in action and [c.text for c in err.commands] == ["type dfr"]
    _absent(_shown(err))


@pytest.mark.parametrize("marker", ["STATE_DIRECTORY", "NOTIFY_SOCKET"])
def test_the_service_is_told_to_check_its_unit(default_file: Path, marker: str) -> None:
    """run under systemd: an old unit has no EnvironmentFile=, so the file sets the variable and
    run never gets it."""
    service = {marker: "/var/lib/dsql-fallback-replicator"}
    err = _missing(service)
    assert (err.why or "").endswith(f"; {default_file} does not exist")
    assert (err.action or "").endswith("then start replication again: the replicator reads the file when it "
                                       "starts")
    assert [c.text for c in err.commands] == [f"dfr config set-password {VAR}", "dfr start"]
    default_file.write_text(f"{PASSWORD_LINE}\n")
    err = _missing(service)
    assert (err.why or "").endswith(f"; the service gets the variables of {default_file} only if its unit reads "
                                    "that file")
    # The file may not set it, or the unit may not read the file: the password first, then the unit.
    assert (err.action or "") == (f"put it in {default_file} (asked twice, not shown), and check that the unit has "
                                  f"EnvironmentFile=-{default_file} (an older unit does not: install this version's "
                                  "unit, then reload systemd); then start replication again")
    assert [c.text for c in err.commands] == [f"dfr config set-password {VAR}",
                                              "sudo systemctl cat dsql-fallback-replicator",
                                              "sudo systemctl daemon-reload", "dfr start"]
    _absent(_shown(err))


# --------------------------------------------------------------------------- authentication fails


def _refused(monkeypatch: pytest.MonkeyPatch, message: str = 'FATAL:  password authentication failed for user '
                                                          '"dfr_run"') -> list[str]:
    tried: list[str] = []

    def refuse(target: Any, port: int, creds: Any, *args: Any) -> Any:
        tried.append(creds.password)
        raise psycopg.OperationalError(f"connection failed: {message}")

    monkeypatch.setattr(connect, "_connect_postgresql", refuse)
    return tried


class _Session:
    def __init__(self, **_: Any) -> None:
        pass

    def client(self, _: str) -> Any:
        return types.SimpleNamespace(
            get_secret_value=lambda **_: {"SecretString": '{"username": "dfr_run", "password": "%s"}' % "Wombat-7"},
            generate_db_auth_token=lambda **_: "token")


_RUN = {"username": "dfr_run", "password_env": VAR}
_WRONG = f"{VAR} does not hold the password of dfr_run: "
_SET = f"dfr config set-password {VAR}"


@pytest.mark.parametrize(("credentials", "where", "action", "commands"), [
    # run under systemd: start it again, after clearing the sentinel the failures may have written.
    (_RUN, {"STATE_DIRECTORY": "/var/lib/dsql-fallback-replicator"},
     _WRONG + f"put the right one in {DEFAULT_ENV_FILE}, then start replication again (the replicator reads the "
     "file only when it starts; the restart limit is cleared first, in case the failures reached it)",
     [_SET, "dfr start"]),                    # S8, S30: dfr start clears the restart limit and restarts
    # A command through the wrapper: run it again; set-password says whether the service restarts.
    (_RUN, {ENV_FILE_ENV: "/srv/dfr/env"},
     _WRONG + "put the right one in /srv/dfr/env and run the command again (each command reads the file); "
     "config set-password says how the service reads it too", [_SET]),
    (_RUN, {},
     _WRONG + f"put the right one in {DEFAULT_ENV_FILE} and run the command again through the dfr wrapper, which "
     "reads that file; outside the host, export it in this shell instead (read -rs keeps it off the command line)",
     [_SET]),
    # Lowercase fragments that say what was tried again (X4, E7).
    ({"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-run"}, {},
     "the secret's username and password do not match the database account (the secret was read again just now "
     "and still failed): fix one of them", []),
    ({"iam_auth": True, "username": "dfr_run"}, {},
     "check that the database user is set up for IAM database authentication and that rds-db:connect allows it "
     "(a new token was made just now and still failed)", []),
])
def test_an_authentication_failure_says_what_to_fix_for_each_method(monkeypatch: pytest.MonkeyPatch,
                                                                     credentials: dict[str, Any],
                                                                     where: dict[str, str], action: str,
                                                                     commands: list[str]) -> None:
    """Each attempt reads the credentials (a rotated secret is read again). A variable reads the
    same again: the fix is the environment file, then whatever reads it again."""
    tried = _refused(monkeypatch)
    target = TargetConfig.model_validate(_config(credentials)["target"])
    resolver = CredentialResolver(session_factory=_Session, environ={VAR: PASSWORD, **where})
    with pytest.raises(ReplicatorError) as caught:
        connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")
    assert len(tried) == 2
    assert action in (caught.value.action or "") and "dfr password" not in (caught.value.action or "")
    assert [c.text for c in caught.value.commands] == commands
    # The refusal says who was refused and with what; where is in the detail (E7).
    how = "IAM token" if credentials.get("iam_auth") else "user or password"
    assert caught.value.what == f"the target refused the login of dfr_run ({how})"
    assert (caught.value.why or "").startswith("app said: ")              # the cluster, by its name
    assert (caught.value.detail or "").startswith(f"{HOST}:5432/postgres as dfr_run: ")
    _absent(_shown(caught.value))


@pytest.mark.parametrize("host", ["127.0.0.1", "10.0.1.25", "fd00::25"])
def test_a_login_refused_by_an_address_names_the_whole_address(host: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """dev/compose's 127.0.0.1, or a target given by its address: never ``127 said:`` (the review of
    K1, E7)."""
    _refused(monkeypatch)
    target = TargetConfig.model_validate(_config({"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:"
                                                                "111122223333:secret:dfr-run"}, host=host)["target"])
    resolver = CredentialResolver(session_factory=_Session, environ={})
    with pytest.raises(ReplicatorError) as caught:
        connect.open_target(target, target.credentials, resolver=resolver, region="ap-northeast-2")
    assert (caught.value.why or "").startswith(f"{host} said: "), caught.value.why


# --------------------------------------------------------------------------- never in any output


def test_the_configuration_never_shows_a_password_written_in_it(tmp_path: Path) -> None:
    """A password written where the variable's name goes, or under a key that does not exist,
    is refused without being repeated."""
    path = tmp_path / "c.yaml"
    for credentials in ({"username": "dfr_run", "password_env": PASSWORD},
                        {"username": "dfr_run", "password_env": "wombat7"},
                        {"username": "dfr_run", "password_env": VAR, "password": PASSWORD}):
        path.write_text(yaml.safe_dump(_config(credentials)))
        with pytest.raises(ConfigError) as caught:
            load_config(path, environ={})
        assert "target.credentials" in (caught.value.why or "")
        _absent(_shown(caught.value))
    path.write_text(yaml.safe_dump(_config({"username": "dfr_run", "password_env": VAR})))
    for environ, overrides in (({"DFR__TARGET__CREDENTIALS__PASSWORD": PASSWORD}, ()),
                               ({}, (f"target.credentials.password={PASSWORD}",)),
                               ({}, (f"target.credentials.password_env={PASSWORD}",))):
        with pytest.raises(ConfigError) as caught:
            load_config(path, environ=environ, overrides=overrides)
        _absent(_shown(caught.value))


def test_password_env_takes_only_a_variable_name() -> None:
    assert CredentialsConfig(username="u", password_env="DFR_TARGET_PASSWORD").password_env == "DFR_TARGET_PASSWORD"
    for wrong, said in (("dfr_target_password", "must be the name of an environment variable in capitals"),
                        ("", "must be the name"), ("1PW", "must be the name"), ("DFR TARGET", "must be the name"),
                        ("DFR__TARGET__X", "must not start with DFR__")):
        with pytest.raises(ValueError, match=said):
            CredentialsConfig(username="u", password_env=wrong)


def test_the_descriptions_say_where_the_variable_comes_from() -> None:
    fields = CredentialsConfig.model_fields
    described = " ".join((fields["password_env"].description or "").split())
    assert "Secrets Manager is not available" in described and DEFAULT_ENV_FILE in described
    assert "owner root, group dfr, mode 0640" in described and "dfr start restarts it" in described
    assert "never the password itself" in described
    assert "the variable holds only the password" in (fields["username"].description or "")
    assert (fields["secret_arn"].description or "").startswith("Secrets Manager secret holding username and "
                                                                "password. Recommended")


ADMIN_VAR = "DFR_TEST_ADMIN_PASSWORD"
ADMIN_PASSWORD = "Quokka-9 &x;y,z"        # what the patterns stop at: a space, &, ; and ,


def test_init_prints_its_connection_line_without_the_password(init: Any,  # noqa: F811 - the harness fixture
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    """init for real (test_init_frozen's harness), with the real open_target down to the driver:
    the passwords reach the driver, and init's output, "connected to ... (writer)" included, has
    neither."""
    sent: dict[str, str] = {}
    raw = types.SimpleNamespace(rollback=lambda: None, close=lambda: None)
    monkeypatch.setattr(mysql.connector, "connect", lambda **kwargs: sent.update({kwargs["user"]: kwargs["password"]})
                        or raw)
    monkeypatch.setattr(connect, "_require_tls", lambda db, target: None)
    monkeypatch.setattr(connect, "_require_writer", lambda db: None)
    monkeypatch.setattr(connect.TargetDb, "rollback", lambda self: None)
    resolver = CredentialResolver(environ={VAR: PASSWORD, ADMIN_VAR: ADMIN_PASSWORD})
    state = Target()

    def open_target(cfg: ReplicatorConfig, admin: bool = False) -> Any:
        creds = cfg.target.admin_credentials if admin and cfg.target.admin_credentials else cfg.target.credentials
        db = FakeDb(state)
        db.description = connect.open_target(cfg.target, creds, resolver=resolver,  # type: ignore[misc]
                                             region="ap-northeast-2").description
        return db

    base = frozen_config()
    cfg = base.model_copy(update={"target": base.target.model_copy(update={
        "credentials": CredentialsConfig(username="dfr_run", password_env=VAR),
        "admin_credentials": CredentialsConfig(username="dfr_admin", password_env=ADMIN_VAR)})})
    _, out = init(state, cfg, open_target=open_target, verbose=True)     # the connection line is a passed check
    assert sent == {"dfr_admin": ADMIN_PASSWORD, "dfr_run": PASSWORD}
    # The account first, then where (G06-check-before-init-verbose).
    assert f"connected as dfr_admin (writer) to {cfg.target.host}:3306" in " ".join(out.split())
    _absent(out)
    assert ADMIN_PASSWORD not in out and "Quokka" not in out


@pytest.mark.parametrize("echoed", [
    f"invalid connection option: host={HOST} password={PASSWORD} sslmode=verify-full",
    f"FATAL: {VAR}={PASSWORD} rejected",
    f"options: {{'password': '{PASSWORD}'}}",
    f"unexpected value {PASSWORD!r} for an option",          # no key at all: only the value tells
])
def test_driver_messages_and_init_checklist_hide_the_password(monkeypatch: pytest.MonkeyPatch, echoed: str) -> None:
    """A driver that echoes the connection settings. The patterns alone stop at the space or ;
    in the password; the value the resolver read is masked wherever it appears."""
    tried = _refused(monkeypatch, echoed)
    target = TargetConfig.model_validate(_config(_RUN)["target"])
    with pytest.raises(ReplicatorError) as caught:
        connect.open_target(target, target.credentials, resolver=CredentialResolver(environ={VAR: PASSWORD}),
                            region="ap-northeast-2")
    assert tried == [PASSWORD]
    checks = Checklist()
    checks.add_error("target", ReplicatorError("x", why=echoed, action=f"{VAR}={PASSWORD}"))
    for shown in (_shown(caught.value), checks.render()):
        assert "***" in shown, shown
        _absent(shown)


def test_logs_and_status_mask_what_a_message_carries() -> None:
    resolver = CredentialResolver(environ={VAR: PASSWORD})
    creds = CredentialsConfig(username="dfr_run", password_env=VAR)
    assert resolver.resolve(creds, host=HOST, port=5432, region="ap-northeast-2").password == PASSWORD
    formatter = JsonFormatter()
    record = logging.LogRecord("dsql_fallback_replicator", logging.ERROR, __file__, 1,
                               f"reconnect failed: password={PASSWORD} {VAR}={PASSWORD}", None, None)
    # A field that is not a string is redacted only as the JSON line, where " is written \".
    record.fields = {"why": f'{{"password": "{PASSWORD}"}}', "settings": {"conninfo": f"password={PASSWORD}"}}
    try:
        raise RuntimeError(f"{VAR}={PASSWORD}")
    except RuntimeError:
        record.exc_info = sys.exc_info()
    line = formatter.format(record)
    assert VAR in line
    _absent(line)

    class Services:
        def open_target(self, cfg: Any, **_: Any) -> Any:
            resolver.resolve(cfg.target.credentials, host=HOST, port=5432, region="ap-northeast-2")
            raise ReplicatorError("cannot connect", why=f"password={PASSWORD}", action=f"{VAR}={PASSWORD}")

    cfg = ReplicatorConfig.model_validate(_config(_RUN))
    out = io.StringIO()
    code = run_status(cfg, Services(), config_label="c.yaml", out=out, watch=0.0, sleep=lambda _: None,  # type: ignore[arg-type]
                      iterations=1)
    assert code == StatusExitCode.UNAVAILABLE and "cannot connect" in out.getvalue()
    _absent(out.getvalue())


# --------------------------------------------------------------------------- the commands, end to end


def _forget(monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """main() writes the file's variables into os.environ: undo that after the test."""
    for name in names:
        monkeypatch.setenv(name, "x")
        monkeypatch.delenv(name)


def test_a_command_reads_the_password_from_the_wrappers_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                            capsys: pytest.CaptureFixture[str]) -> None:
    """sudo -u dfr drops the shell's environment: the wrapper names the file (DFR_ENV_FILE) and the
    command reads it, so status, init and rollback get the password run gets from systemd."""
    _forget(monkeypatch, VAR, ENV_FILE_ENV)
    config = tmp_path / "c.yaml"
    config.write_text(yaml.safe_dump(_config({"username": "dfr_run", "password_env": VAR})))
    path = _env_file(tmp_path, f"# the run account\n{PASSWORD_LINE}\n")
    # A driver that echoes the password it was given, as the worst case.
    tried = _refused(monkeypatch, f'FATAL:  password authentication failed for user "dfr_run" ({HOST} '
                                  f"password={PASSWORD})")
    monkeypatch.setenv(ENV_FILE_ENV, str(path))
    assert main([str(config), "status"]) == StatusExitCode.UNAVAILABLE
    assert tried == [PASSWORD, PASSWORD]                  # from the file, twice: the auth retry
    captured = capsys.readouterr()
    assert (f"{VAR} does not hold the password of dfr_run: put the right one in {path} and run the command "
            "again") in " ".join(captured.err.split())
    assert f"    dfr config set-password {VAR}\n" in captured.err
    _absent(captured.out, captured.err)
    # Without the variable: its name, the file, and how to set it; never a value.
    path.write_text("# emptied\n")
    monkeypatch.delenv(VAR)
    assert main([str(config), "status"]) == StatusExitCode.UNAVAILABLE
    err = capsys.readouterr().err
    # The default screen: line 1 and one next: (the 2026-12-18 skeleton); the why is the full
    # rendering's (--verbose, the record).
    lines = err.splitlines()
    assert lines[0] == f"error: environment variable {VAR} is not set", err
    assert [line for line in lines if line.startswith("next:")] == [f"next: [host] {put_it_in(str(path))}:"], err
    assert f"    dfr config set-password {VAR}" in lines and "does not set it" not in err
    assert max(map(len, lines)) <= 76, err
    assert main([str(config), "status", "--verbose"]) == StatusExitCode.UNAVAILABLE
    flat = " ".join(capsys.readouterr().err.split())                      # S27: wrapped at 76 columns
    assert f"environment variable {VAR} is not set" in flat and f"{path} ({ENV_FILE_ENV}) does not set it" in flat
    assert WRAPPER_READS in flat
    # A file other users can open is refused before the configuration is read.
    path.write_text(f"{PASSWORD_LINE}\n")
    path.chmod(0o644)
    assert main([str(config), "--debug", "status"]) == StatusExitCode.UNAVAILABLE
    captured = capsys.readouterr()
    assert "open to every user" in captured.err
    _absent(captured.out, captured.err)
