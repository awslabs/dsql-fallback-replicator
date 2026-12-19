# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr shell``: the SQL client on the target or on DSQL as the replicator connects. Looking at
the target took the password out of the secret by hand, the CA bundle's path in the package and a
connection string of ten words (the hands-on test, 2026-12-01)."""

from __future__ import annotations

import io
import re
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import certs
from dsql_fallback_replicator.cli import shell_cmd
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.target.credentials import ResolvedCredentials

from .runnable_checks import problems

# The corrected commands of the refusals hold the operator's SQL as a placeholder (G12-16), which a
# read-only check cannot judge; the --yes form is the fix of an option typed after the SQL's
# (--yes kept where it was typed: it changes nothing since G12, in a terminal or without one).
YOUR_SQL = "<your SQL>"
FIXES = (("shell-write", YOUR_SQL), ("shell-write", "<SQL 1>"), ("with-yes", f"--write --yes -c '{YOUR_SQL}'"))
CLONE_HOST = "dfr-handson-fallback.cluster-example0hash.ap-northeast-2.rds.amazonaws.com"

KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-x-AbC123"


def _cfg(engine: str, **target: Any) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "exampleclusterid0123456789", "kinesis_stream_arn": KINESIS,
                   "database_role": "admin"},
        "target": {"engine": engine, "host": "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com",
                   "database": "app", "credentials": {"secret_arn": SECRET}, **target}})


class _Resolver:
    def __init__(self) -> None:
        self.asked: list[Any] = []

    def resolve(self, creds: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
        self.asked.append((creds, host, port, region))
        return ResolvedCredentials("pgadmin", "s3cret-from-the-secret")


def test_the_target_shell_is_psql_with_the_secret_and_verify_full() -> None:
    resolver = _Resolver()
    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), ["-c", "SELECT 1"], resolver=resolver, environ={})
    assert shell.argv == [
        "psql", "-X",
        "host=app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com port=5432 dbname=app user=pgadmin "
        f"sslmode=verify-full sslrootcert={certs.path(certs.RDS_BUNDLE)}",
        "-c", "SELECT 1"]
    assert shell.env["PGPASSWORD"] == "s3cret-from-the-secret"
    assert "s3cret" not in " ".join(shell.argv) + shell.line          # on no command line, in no output
    assert resolver.asked[0][1:] == ("app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com", 5432,
                                     "ap-northeast-2")
    # Read-only, dfr says nothing before the client (G12-03: the read-only banners went).
    assert shell.line == ""


def test_the_target_shell_on_mysql_verifies_the_server_certificate() -> None:
    shell = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={})
    assert shell.argv[:4] == ["mysql", "--host=app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com",
                              "--port=3306", "--user=pgadmin"]
    assert f"--ssl-ca={certs.path(certs.RDS_BUNDLE)}" in shell.argv and "--ssl-verify-server-cert" in shell.argv
    assert shell.env["MYSQL_PWD"] == "s3cret-from-the-secret"


def test_the_dsql_shell_uses_an_admin_token() -> None:
    asked: list[Any] = []

    class Client:
        def generate_db_connect_admin_auth_token(self, **kw: Any) -> str:
            asked.append(kw)
            return "token-for-admin"

    class Session:
        def __init__(self, region_name: str) -> None:
            self.region = region_name

        def client(self, name: str) -> Client:
            assert name == "dsql"
            return Client()

    shell = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=Session, environ={}, terminal=True)
    host = "exampleclusterid0123456789.dsql.ap-northeast-2.on.aws"
    # An hour, Aurora DSQL's longest connection: psql's reconnect within it gets in (the default is 15 minutes).
    assert asked == [{"Hostname": host, "Region": "ap-northeast-2", "ExpiresIn": 3600}]
    # The reconnect note is the runbook's (SQL shells): the one line says only that it can write.
    assert shell.line == shell_cmd.DSQL_TERMINAL and "reconnect" not in shell.line
    assert shell.argv == ["psql", "-X", f"host={host} port=5432 dbname=postgres user=admin sslmode=verify-full "
                                  f"sslrootcert={certs.path(certs.AMAZON_TRUST_ROOTS)}"]
    assert shell.env["PGPASSWORD"] == "token-for-admin"


@pytest.mark.parametrize(("engine", "client", "command"), [
    ("aurora-postgresql", "psql", "sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16"),
    ("aurora-mysql", "mysql", "sudo dnf install -y mariadb1011")])
def test_a_missing_client_says_what_to_install(monkeypatch: Any, engine: str, client: str, command: str) -> None:
    """The command is one line: '(install.sh installs it)' after it did not run as printed.
    psql's tries postgresql16 too: an older Amazon Linux release has no postgresql17. It is
    refused before the freeze is read, which can take 5 seconds."""
    monkeypatch.setenv("PATH", "")
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: pytest.fail("the freeze was read"))
    monkeypatch.setattr(shell_cmd, "target_shell",
                        lambda cfg, extra, **kw: shell_cmd.Shell(["psql"], {"PATH": ""}, ""))
    with pytest.raises(ReplicatorError, match=f"{client} is not installed on this host") as refused:
        shell_cmd.run_shell(_cfg(engine), "target", [])
    assert [c.text for c in refused.value.commands] == [command] and refused.value.action == "install it"
    assert "install.sh" in (refused.value.why or "")                  # for --verbose (G12-17)
    assert int(refused.value.exit_code) == 1
    # A refusal: nothing ran (G12-17); the why is not on the screen, and no details: line.
    assert format_error(refused.value) == (f"refused: {client} is not installed on this host\n\n"
                                           f"next: [host] install it:\n    {command}")
    assert max(len(line) for line in format_error(refused.value).splitlines()) <= 76


def test_shell_arguments() -> None:
    args = parse_args(["c.yaml", "shell", "target", "-c", "SELECT 1"])
    assert args.which == "target" and args.rest == ["-c", "SELECT 1"]
    assert parse_args(["c.yaml", "shell", "dsql"]).rest == []
    with pytest.raises(SystemExit):
        parse_args(["c.yaml", "shell", "original"])


# --------------------------------------------------------------------------- the review of 2026-12-02

ENVIRON = {"PATH": "/usr/bin:/bin", "HOME": "/var/lib/dsql-fallback-replicator", "LANG": "C.UTF-8",
           "LC_ALL": "C.UTF-8", "TERM": "xterm", "PAGER": "less", "LESS": "-R",
           "DFR_TARGET_PASSWORD": "from-the-env-file", "DFR_ADMIN_PASSWORD": "admin-from-the-env-file",
           "AWS_SECRET_ACCESS_KEY": "x", "SUDO_USER": "ssm-user", "PGOPTIONS": "-c something=else"}


def test_the_client_gets_a_small_environment_without_the_env_files_passwords() -> None:
    """envfile.load put DFR_* passwords in os.environ; the client and any \\! child of it got them."""
    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ=ENVIRON)
    assert set(shell.env) == {"PATH", "HOME", "LANG", "LC_ALL", "TERM", "PAGER", "LESS", "PSQL_HISTORY",
                              "MYSQL_HISTFILE", "PGPASSWORD", "PGAPPNAME", "PGOPTIONS"}
    assert "from-the-env-file" not in " ".join(shell.env.values())
    assert shell.env["PSQL_HISTORY"] == shell.env["MYSQL_HISTFILE"] == "/dev/null"
    mysql = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ=ENVIRON)
    assert "DFR_ADMIN_PASSWORD" not in mysql.env and mysql.env["MYSQL_HISTFILE"] == "/dev/null"
    assert shell_cmd.child_environment({})["PATH"]                 # a PATH even when none was set


def test_the_postgresql_target_is_read_only_unless_write() -> None:
    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={})
    assert shell.env["PGOPTIONS"] == "-c TimeZone=UTC -c default_transaction_read_only=on"
    assert shell.line == ""                    # no read-only banner, and no write command after it (G12-03)
    written = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={}, write=True)
    assert written.env["PGOPTIONS"] == "-c TimeZone=UTC" and written.argv[:2] == ["psql", "-X"]
    assert written.line == "read-write on the target: replication writes here too"


def test_the_mysql_target_is_read_only_unless_write() -> None:
    shell = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={})
    assert "--init-command=SET SESSION TRANSACTION READ ONLY" in shell.argv and shell.line == ""
    written = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={}, write=True)
    assert not any(word.startswith("--init-command") for word in written.argv)


def test_the_dsql_shell_in_a_terminal_says_nothing_guards_it() -> None:
    """Aurora DSQL refuses default_transaction_read_only (not among its session parameters): a
    terminal session has no read-only setting, and its one line says so first (G12-11)."""
    class Client:
        def generate_db_connect_admin_auth_token(self, **kw: Any) -> str:
            return "token"

    class Session:
        def __init__(self, region_name: str) -> None:
            pass

        def client(self, name: str) -> Client:
            return Client()

    shell = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=Session, environ=ENVIRON,
                                 terminal=True)
    assert "PGOPTIONS" not in shell.env and "DFR_TARGET_PASSWORD" not in shell.env
    assert shell.env["PSQL_HISTORY"] == "/dev/null"
    assert shell.argv[3:] == []                                         # not wrapped: nothing to wrap
    assert shell.line == "read-write on DSQL: a terminal session is not read-only (-c and -f are)"
    assert len(shell.line) == 71


@pytest.mark.parametrize(("tls", "mariadb", "oracle"), [
    ("verify-full", ["--ssl-ca={ca}", "--ssl-verify-server-cert"], ["--ssl-mode=VERIFY_IDENTITY", "--ssl-ca={ca}"]),
    ("require", ["--ssl", "--disable-ssl-verify-server-cert"], ["--ssl-mode=REQUIRED"]),
    ("disable", ["--skip-ssl"], ["--ssl-mode=DISABLED"]),
])
def test_the_tls_options_follow_the_mysql_clients_flavour(tls: str, mariadb: list[str], oracle: list[str]) -> None:
    """Oracle MySQL 8 has no --ssl, --skip-ssl or --ssl-verify-server-cert: unknown option."""
    ca = certs.path(certs.RDS_BUNDLE)
    cfg = _cfg("aurora-mysql", tls=tls, **({"host": "127.0.0.1"} if tls == "disable" else {}))  # loopback only
    for client, expected in ((shell_cmd.MysqlClient("mariadb", "mariadb"), mariadb),
                             (shell_cmd.MysqlClient("mysql", "mysql"), oracle)):
        shell = shell_cmd.target_shell(cfg, [], resolver=_Resolver(), environ={}, mysql=client)
        assert shell.argv[0] == client.command
        assert shell.argv[4:4 + len(expected)] == [word.format(ca=ca) for word in expected]


def test_dash_c_runs_sql_on_both_engines() -> None:
    """mysql's -c is --comments: the SQL was taken for a database name."""
    mysql = shell_cmd.target_shell(_cfg("aurora-mysql"), ["-c", "SELECT 1"], resolver=_Resolver(), environ={})
    assert mysql.argv[-2:] == ["-e", "SELECT 1"]
    assert shell_cmd.mysql_arguments(["--command=SELECT 1", "-t"]) == ["--execute=SELECT 1", "-t"]
    psql = shell_cmd.target_shell(_cfg("aurora-postgresql"), ["-c", "SELECT 1"], resolver=_Resolver(), environ={})
    assert psql.argv[-2:] == ["-c", "SELECT 1"]


@pytest.mark.parametrize(("words", "expected"), [
    (["-t", "-c", "SELECT 1"], ["-t", "-e", "SELECT 1"]),                 # not only a leading one
    (["--table", "--command", "SELECT 1"], ["--table", "--execute", "SELECT 1"]),
    (["--table", "--command=SELECT 1"], ["--table", "--execute=SELECT 1"]),
    (["-cSELECT 1"], ["-e", "SELECT 1"]),
    (["-e", "SELECT 1", "-t"], ["-e", "SELECT 1", "-t"]),                 # mysql's own, left as it is
    (["-t", "--", "-c", "x"], ["-t", "--", "-c", "x"]),                   # after --, the client's as given
])
def test_dash_c_becomes_dash_e_wherever_it_is(words: list[str], expected: list[str]) -> None:
    """Only a leading -c was changed: -t -c 'SELECT 1' took the SQL for a database name."""
    assert shell_cmd.mysql_arguments(words) == expected


@pytest.mark.parametrize("words", [["-c", "SELECT 1", "-c", "SELECT 2"], ["-c", "SELECT 1", "-e", "SELECT 2"],
                                   ["-t", "-c"]])
def test_more_than_one_sql_text_or_none_is_refused_on_mysql(words: list[str]) -> None:
    """mysql runs only the last -e: the first SQL would be dropped without a word."""
    with pytest.raises(ReplicatorError) as refused:
        shell_cmd.mysql_arguments(words)
    assert int(refused.value.exit_code) == 2 and refused.value.commands[0].text.startswith("dfr shell target -c ")
    assert problems(refused.value.commands, known_placeholders=[YOUR_SQL], tolerate=FIXES) == []
    assert refused.value.commands[0].text in ("dfr shell target -c '<your SQL>'",
                                              "dfr shell target -c '<SQL 1>; <SQL 2>'")


@pytest.mark.parametrize("word", ["--init-command=SET NAMES utf8mb4", "--init_command=SET NAMES utf8mb4",
                                  "--loose-init-command=SET NAMES utf8mb4", "--init-comm=SET NAMES utf8mb4",
                                  "--init-command", "--maximum-init-command=SET NAMES utf8mb4",
                                  "--skip-init-command", "--loose-disable-init-command"])
def test_an_init_command_of_ones_own_is_refused_while_read_only(word: str) -> None:
    """The client keeps the last --init-command: the operator's replaced SET SESSION TRANSACTION READ
    ONLY while the banner said read-only."""
    # mysql 8.4 against a server that logs each query: --maximum-init-command=X ran X alone, and
    # --skip-init-command or --disable-init-command ran 0 in place of the read-only setting.
    words = [word, "SET NAMES utf8mb4"] if word == "--init-command" else [word]
    for client in (shell_cmd.MysqlClient("mariadb", "mariadb"), shell_cmd.MysqlClient("mysql", "mysql")):
        with pytest.raises(ReplicatorError, match="read-only setting") as refused:
            shell_cmd.target_shell(_cfg("aurora-mysql"), words, resolver=_Resolver(), environ={}, mysql=client)
        assert refused.value.commands[0].text.startswith("dfr shell target --write --init-command=")
        assert problems(refused.value.commands) == []
    written = shell_cmd.target_shell(_cfg("aurora-mysql"), words, resolver=_Resolver(), environ={}, write=True)
    assert written.argv[-len(words):] == words
    kept = shell_cmd.target_shell(_cfg("aurora-mysql"), ["--init-command-add=SET NAMES utf8mb4"],
                                  resolver=_Resolver(), environ={})         # it adds to the read-only setting
    assert kept.argv[-2:] == [shell_cmd.READ_ONLY_MYSQL, "--init-command-add=SET NAMES utf8mb4"]


def test_values_with_a_space_are_quoted_in_the_connection_string() -> None:
    """The service passes them as keywords; the shell's string split them: missing "=" after "bundle.pem"."""
    from psycopg.conninfo import conninfo_to_dict

    ca = "/etc/dsql-fallback-replicator/ca bundle's.pem"
    cfg = _cfg("aurora-postgresql", database="my db", tls_ca_file=ca)
    shell = shell_cmd.target_shell(cfg, [], resolver=_Resolver(), environ={})
    assert conninfo_to_dict(shell.argv[2]) == {
        "host": "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com", "port": "5432", "dbname": "my db",
        "user": "pgadmin", "sslmode": "verify-full", "sslrootcert": ca}


def test_an_iam_token_on_the_target_adds_no_line() -> None:
    """The IAM token's 15 minutes are the runbook's (SQL shells, G12-10): the client's own
    reconnect error says it when it happens. The token goes to the client as its password."""
    class Iam(_Resolver):
        def resolve(self, creds: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
            return ResolvedCredentials("dfr_iam", "token", iam=True)

    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=Iam(), environ={})
    assert shell.line == "" and shell.env["PGPASSWORD"] == "token"
    written = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=Iam(), environ={}, write=True)
    assert written.line == shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={},
                                                  write=True).line


def test_the_mysql_client_and_its_flavour_are_found(tmp_path: Any) -> None:
    def client(name: str) -> None:
        (tmp_path / name).write_text("#!/bin/sh\n")
        (tmp_path / name).chmod(0o755)

    versions = {"mysql": "mysql  Ver 8.4.10 for Linux on x86_64 (MySQL Community Server - GPL)\n"}
    seen: list[list[str]] = []

    def run(argv: list[str], **kw: Any) -> Any:
        seen.append(argv)
        return type("Done", (), {"stdout": versions.get(argv[0].rsplit("/", 1)[-1], ""), "stderr": ""})()

    assert shell_cmd.find_mysql_client(str(tmp_path), run=run) is None
    client("mysql")
    assert shell_cmd.find_mysql_client(str(tmp_path), run=run) == shell_cmd.MysqlClient("mysql", "mysql")
    versions["mysql"] = "mysql  Ver 15.1 Distrib 10.11.6-MariaDB, for Linux (x86_64) using  EditLine wrapper\n"
    assert shell_cmd.find_mysql_client(str(tmp_path), run=run) == shell_cmd.MysqlClient("mysql", "mariadb")
    client("mariadb")                    # MariaDB 11 deprecates the mysql name: mariadb first
    assert shell_cmd.find_mysql_client(str(tmp_path), run=run) == shell_cmd.MysqlClient("mariadb", "mariadb")
    assert seen[-1] == [str(tmp_path / "mariadb"), "--version"]


def test_write_and_the_client_reach_the_shell(monkeypatch: Any) -> None:
    got: dict[str, Any] = {}

    def target_shell(cfg: Any, extra: Any, **kw: Any) -> shell_cmd.Shell:
        got.update(kw, extra=list(extra))
        return shell_cmd.Shell(["sh"], {"PATH": "/bin:/usr/bin"}, "banner\n")

    monkeypatch.setattr(shell_cmd, "target_shell", target_shell)
    oracle = shell_cmd.MysqlClient("mysql", "mysql")
    monkeypatch.setattr(shell_cmd, "find_mysql_client", lambda path: oracle)
    monkeypatch.setattr(shell_cmd, "run_client", lambda shell: 0)
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: None)
    assert shell_cmd.run_shell(_cfg("aurora-mysql"), "target", ["--write", "--", "-c", "SELECT 1"]) == 0
    assert got == {"write": True, "mysql": oracle, "freeze": None, "extra": ["-c", "SELECT 1"]}
    shell_cmd.run_shell(_cfg("aurora-mysql"), "target", [], write=True)
    assert got["write"] is True
    shell_cmd.run_shell(_cfg("aurora-mysql"), "target", ["--", "-c", "--write"])
    assert got["write"] is False and got["extra"] == ["-c", "--write"]       # after --, the client's


@pytest.mark.parametrize("rest", [["-c", "SELECT 1", "--write"], ["-t", "--write", "--", "x"]])
def test_write_after_the_clients_words_is_refused(rest: list[str]) -> None:
    """psql stopped at 'unrecognized option --write', with nothing pointing to dfr's flag."""
    with pytest.raises(ReplicatorError, match="--write goes right after target") as refused:
        shell_cmd.client_arguments(rest)
    assert int(refused.value.exit_code) == 2
    # The placeholder, never the operator's SQL echoed back (G12-16): it runs nothing as pasted.
    assert [c.text for c in refused.value.commands] == ["dfr shell target --write -c '<your SQL>'"]
    assert format_error(refused.value) == ("error: --write goes right after target\n\n"
                                           "next: [host] put --write right after target:\n"
                                           "    dfr shell target --write -c '<your SQL>'")
    assert shell_cmd.client_arguments(["--write", "-c", "SELECT 1"]) == (True, False, ["-c", "SELECT 1"])
    assert shell_cmd.client_arguments(["-c", "x", "--", "--write"]) == (False, False, ["-c", "x", "--", "--write"])


def test_write_after_the_clients_words_on_dsql_goes_right_after_dsql() -> None:
    """dfr shell dsql takes --write now (S23): P0 refused it, since DSQL was read-write without it."""
    with pytest.raises(ReplicatorError, match="--write goes right after dsql") as refused:
        shell_cmd.client_arguments(["-c", "SELECT 1", "--write"], "dsql")
    assert int(refused.value.exit_code) == 2 and [c.text for c in refused.value.commands] == [
        "dfr shell dsql --write -c '<your SQL>'"]
    assert problems(refused.value.commands, known_placeholders=[YOUR_SQL]) == []
    # G12-16, the main path's: line 1, then next: at column 0 and tagged; the why is the log's.
    assert format_error(refused.value) == ("error: --write goes right after dsql\n\n"
                                           "next: [host] put --write right after dsql:\n"
                                           "    dfr shell dsql --write -c '<your SQL>'")
    assert "unknown option" in format_error(refused.value, verbose=True)
    # --yes given late too, or given right after dsql: the fix keeps it after --write.
    for rest in (["-c", "x", "--yes"], ["--write", "-c", "x", "--yes"], ["--yes", "-c", "x", "--write"]):
        with pytest.raises(ReplicatorError) as refused:
            shell_cmd.client_arguments(rest, "dsql")
        assert [c.text for c in refused.value.commands] == ["dfr shell dsql --write --yes -c '<your SQL>'"], rest
    assert format_error(refused.value).startswith("error: --write goes right after dsql\n")
    with pytest.raises(ReplicatorError) as refused:
        shell_cmd.client_arguments(["--write", "-c", "x", "--yes"], "dsql")
    assert format_error(refused.value) == ("error: --yes goes right after dsql\n\n"
                                           "next: [host] put --yes right after dsql:\n"
                                           "    dfr shell dsql --write --yes -c '<your SQL>'")


def test_ctrl_c_reaches_the_client_not_us(monkeypatch: Any) -> None:
    """subprocess.run killed psql 0.25 s after a Ctrl-C meant to cancel its query; the shell ended
    with 'interrupted'. While the client runs, SIGINT and SIGQUIT go to a handler that does nothing:
    set before it starts, and not SIG_IGN, which the client would keep through exec."""
    import signal
    import subprocess

    started: list[Any] = []
    during: list[Any] = []

    class Proc:
        def __init__(self, argv: list[str], env: dict[str, str]) -> None:
            started.append(argv)

        def wait(self) -> int:
            during.append((signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGQUIT)))
            if len(during) == 2:
                raise KeyboardInterrupt
            return -signal.SIGINT if len(during) == 3 else 3

    monkeypatch.setattr(subprocess, "Popen", Proc)
    before = (signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGQUIT))
    shell = shell_cmd.Shell(["psql", "dsn"], {"PATH": "/usr/bin"}, "")
    assert shell_cmd.run_client(shell) == 3
    assert started == [["psql", "dsn"]]
    nothing = shell_cmd._let_the_client_have_it
    assert during == [(nothing, nothing)] and nothing not in (signal.SIG_IGN, signal.SIG_DFL)
    assert (signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGQUIT)) == before
    with pytest.raises(KeyboardInterrupt):
        shell_cmd.run_client(shell)
    assert (signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGQUIT)) == before
    assert shell_cmd.run_client(shell) == 128 + signal.SIGINT        # as a shell reports a client ended by a signal


TRAPS_INT = """trap 'echo "got INT, staying"' INT
: > "$1/ready"
while [ ! -f "$1/go" ]; do sleep 0.05; done
exit 7
"""


@pytest.mark.parametrize(("client", "code", "said"), [
    (TRAPS_INT, 7, "got INT, staying"),            # psql's way: cancel the query, go on
    (TRAPS_INT.split("\n", 1)[1], 130, ""),        # a client with the default handling: it ends, we do not
])
def test_a_real_ctrl_c_goes_to_the_client(tmp_path: Any, client: str, code: int, said: str) -> None:
    """Ctrl-C as the terminal sends it, to the whole foreground group: dfr and the client."""
    import os
    import signal
    import subprocess
    import sys
    import time

    (tmp_path / "client.sh").write_text(client)
    program = ("import sys; from dsql_fallback_replicator.cli import shell_cmd; sys.exit(shell_cmd.run_client("
               "shell_cmd.Shell(['sh', sys.argv[1], sys.argv[2]], {'PATH': '/bin:/usr/bin'}, '')))")
    dfr = subprocess.Popen([sys.executable, "-c", program, str(tmp_path / "client.sh"), str(tmp_path)],
                           start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 20
        while not (tmp_path / "ready").exists():
            assert dfr.poll() is None and time.monotonic() < deadline, dfr.communicate()
            time.sleep(0.02)
        os.killpg(dfr.pid, signal.SIGINT)
        time.sleep(0.3)
        (tmp_path / "go").write_text("")
        out, err = dfr.communicate(timeout=20)
    finally:
        if dfr.poll() is None:
            os.killpg(dfr.pid, signal.SIGKILL)
    assert dfr.returncode == code, err
    assert said in out and "KeyboardInterrupt" not in err


def test_write_parses_before_or_after_which() -> None:
    before = parse_args(["c.yaml", "shell", "--write", "target", "-c", "CREATE TABLE t (id int)"])
    assert before.write and before.rest == ["-c", "CREATE TABLE t (id int)"]
    after = parse_args(["c.yaml", "shell", "target", "--write"])
    # The parser takes it out of the client's words (S23): the class reads args.write.
    assert after.write and after.rest == [] and shell_cmd.client_arguments(after.rest) == (False, False, [])
    assert not parse_args(["c.yaml", "shell", "target"]).write


# --------------------------------------------------------------------------- the write lines after a freeze (H32)

def _dsql_session(region_name: str) -> Any:
    class Client:
        def generate_db_connect_admin_auth_token(self, **kw: Any) -> str:
            return "token"

    return type("Session", (), {"client": lambda self, name: Client()})()


ROLLBACK_AT = datetime(2026, 12, 2, 5, 19, 48, tzinfo=timezone.utc)
FROZEN = shell_cmd.Freeze(True, ROLLBACK_AT)
# The clauses (G12-02, G12-08, G12-12): what a write does there, on line 1.
REPLICATED = ": replication writes here too"
APPLICATIONS = ", the application's database: writes replicate"


def test_the_target_line_on_a_frozen_target_says_it_is_the_applications_database() -> None:
    """After the freeze the line still said a write is overwritten by the next change from DSQL.
    The rollback's time is dfr status's, not the line's (G12-12)."""
    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={}, write=True,
                                   freeze=FROZEN)
    assert shell_cmd.target_write_line(FROZEN) == ": the application's database"
    assert shell.line == "read-write on the target: the application's database"
    assert REPLICATED not in shell.line and "05:19" not in shell.line
    clone = _cfg("aurora-mysql", host=CLONE_HOST, clone_of="source-seoul-auroramysql")
    lines = [shell_cmd.target_shell(clone, [], resolver=_Resolver(), environ={}, write=True, freeze=freeze).line
             for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None)]
    assert lines == ["read-write on the clone dfr-handson-fallback: replication writes here too",
                     "read-write on the clone dfr-handson-fallback: the application's database",
                     "read-write on the clone dfr-handson-fallback"]
    assert len(lines[0]) == 73


def test_the_dsql_line_after_a_freeze_says_a_write_stays_in_dsql() -> None:
    """After the freeze the DSQL line still said a write replicates to the target. The terminal
    session without --write reads no freeze and claims nothing about it (G12-11)."""
    shell = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session, environ={},
                                 freeze=FROZEN, write=True)
    assert shell.line == "read-write on DSQL: a write here stays in DSQL (replication is frozen)"
    assert len(shell.line) == 70 and APPLICATIONS not in shell.line
    for freeze in (FROZEN, shell_cmd.NOT_FROZEN, None):
        terminal = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session, environ={},
                                        freeze=freeze, terminal=True)
        assert terminal.line == shell_cmd.DSQL_TERMINAL


def test_not_frozen_the_lines_say_writes_replicate_and_unknown_says_neither() -> None:
    """G12-02, G12-12: a clause only when the freeze read says it is true."""
    lines = {}
    for freeze in (shell_cmd.NOT_FROZEN, None):
        lines[freeze, "target"] = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={},
                                                         write=True, freeze=freeze).line
        lines[freeze, "dsql"] = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session,
                                                     environ={}, freeze=freeze, write=True).line
    assert lines == {
        (shell_cmd.NOT_FROZEN, "target"): "read-write on the target: replication writes here too",
        (shell_cmd.NOT_FROZEN, "dsql"): "read-write on DSQL, the application's database: writes replicate",
        (None, "target"): "read-write on the target", (None, "dsql"): "read-write on DSQL"}
    assert len(lines[shell_cmd.NOT_FROZEN, "dsql"]) == 64


def test_a_guarded_session_says_nothing() -> None:
    """The read-only target and DSQL's wrapped input refuse a write: dfr prints no line before the
    client (the walkthrough's C-4 and F-1: the read-only banners went), whatever the freeze."""
    for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None):
        for engine in ("aurora-postgresql", "aurora-mysql"):
            assert shell_cmd.target_shell(_cfg(engine), ["-c", "SELECT 1"], resolver=_Resolver(), environ={},
                                          freeze=freeze).line == ""
            assert shell_cmd.target_shell(_cfg(engine), [], resolver=_Resolver(), environ={}, freeze=freeze).line == ""
        for words, terminal in ((["-c", "SELECT 1"], True), (["-f", "q.sql"], False), ([], False)):
            assert shell_cmd.dsql_shell(_cfg("aurora-postgresql"), words, session_factory=_dsql_session, environ={},
                                        freeze=freeze, terminal=terminal).line == ""


def test_the_target_is_named_as_start_and_status_name_it() -> None:
    """G12-03: the clone by its id (a rehearsal's reads apart from the real one), the database of
    target.existing by its, else the target; never the endpoint, the account or TLS."""
    clone = _cfg("aurora-mysql", host=CLONE_HOST, clone_of="source-seoul-auroramysql").target
    assert shell_cmd.target_where(clone) == "the clone dfr-handson-fallback"
    assert shell_cmd.target_where(_cfg("aurora-mysql").target) == "the target"
    existing = SimpleNamespace(clone_of=None, existing="orders-db", host="orders-db.c.rds.amazonaws.com",
                               noun=lambda: "orders-db")
    assert shell_cmd.target_where(existing) == "the database orders-db"       # type: ignore[arg-type]
    alias = _cfg("aurora-mysql", host="db.example.internal", clone_of="source-seoul-auroramysql").target
    assert shell_cmd.target_where(alias) == "the clone"                        # no RDS endpoint: no id to name


def test_a_write_line_too_long_names_the_target_shorter_and_keeps_its_clause() -> None:
    """G12-08: one line within 76 cells, the clause never dropped; a Hangul id is 2 cells a
    character."""
    from dsql_fallback_replicator.cli.output import cells

    long_id = "dfr-handson-fallback-with-a-long-name"
    clone = _cfg("aurora-mysql", host=f"{long_id}.cluster-example0hash.ap-northeast-2.rds.amazonaws.com",
                 clone_of="source-seoul-auroramysql").target
    assert shell_cmd.target_line(clone, shell_cmd.NOT_FROZEN) == "read-write on the clone: replication writes here too"
    assert shell_cmd.target_line(clone, None) == f"read-write on the clone {long_id}"
    name = "주문데이터베이스주문데이터베이스주문"                      # 2 cells a character
    hangul = SimpleNamespace(clone_of=None, existing=name, host="x", noun=lambda: name)
    line = shell_cmd.target_line(hangul, FROZEN)                              # type: ignore[arg-type]
    assert line == "read-write on the target: the application's database" and cells(line) <= 76


class _MetaDb:
    def __init__(self, version: int = 7, frozen_at: Optional[datetime] = ROLLBACK_AT) -> None:
        self.version, self.frozen_at, self.closed = version, frozen_at, False

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def test_the_freeze_is_read_with_a_short_connection(monkeypatch: Any) -> None:
    from dsql_fallback_replicator.meta import lease, schema

    monkeypatch.setattr(schema, "schema_version", lambda db: db.version)
    monkeypatch.setattr(lease, "read_state", lambda db, **_: SimpleNamespace(frozen_at=db.frozen_at))
    db = _MetaDb()
    assert shell_cmd.read_freeze(_cfg("aurora-mysql"), opener=lambda cfg: db) == FROZEN and db.closed
    assert shell_cmd.read_freeze(_cfg("aurora-mysql"), opener=lambda cfg: _MetaDb(frozen_at=None)) \
        == shell_cmd.NOT_FROZEN
    # Before the first init there is no _dfr_meta: nothing is frozen.
    assert shell_cmd.read_freeze(_cfg("aurora-mysql"), opener=lambda cfg: _MetaDb(version=0)) == shell_cmd.NOT_FROZEN


def test_a_freeze_that_cannot_be_read_in_time_is_unknown(monkeypatch: Any) -> None:
    import threading
    import time

    def refused(cfg: Any) -> Any:
        raise ReplicatorError("cannot connect to the target db:3306 as dfr", why="Access denied")

    assert shell_cmd.read_freeze(_cfg("aurora-mysql"), opener=refused) is None
    release = threading.Event()

    def slow(cfg: Any) -> Any:
        release.wait(5)
        return _MetaDb()

    started = time.monotonic()
    assert shell_cmd.read_freeze(_cfg("aurora-mysql"), opener=slow, timeout=0.2) is None
    assert time.monotonic() - started < 2
    release.set()
    assert shell_cmd.FREEZE_TIMEOUT_SECONDS == 5


def test_the_shell_reads_the_freeze_only_for_write(monkeypatch: Any, capsys: Any) -> None:
    """--write on either side reads it, for its clause (H32); DSQL's terminal without --write and
    every read do not (G12-11, G12-12)."""
    read: list[str] = []
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: read.append("read") or FROZEN)
    monkeypatch.setattr(shell_cmd, "run_client", lambda shell: 0)
    monkeypatch.setattr("shutil.which", lambda name, path=None: f"/usr/bin/{name}")    # psql is installed
    dsql_shell, target_shell = shell_cmd.dsql_shell, shell_cmd.target_shell
    monkeypatch.setattr(shell_cmd, "dsql_shell", lambda cfg, extra, **kw: dsql_shell(
        cfg, extra, session_factory=_dsql_session, environ={"PATH": "/usr/bin"}, **kw))
    monkeypatch.setattr(shell_cmd, "target_shell", lambda cfg, extra, **kw: target_shell(
        cfg, extra, resolver=_Resolver(), environ={"PATH": "/usr/bin"}, **kw))
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], write=True, terminal=True) == 0
    assert capsys.readouterr().err == "read-write on DSQL: a write here stays in DSQL (replication is frozen)\n"
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", ["--write"], terminal=True) == 0
    assert capsys.readouterr().err == "read-write on the target: the application's database\n"
    assert read == ["read", "read"]
    # Input inside BEGIN READ ONLY, a read-only target, DSQL's terminal: no freeze read.
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: pytest.fail("the freeze was read"))
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", ["-c", "SELECT 1"], terminal=True) == 0
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=False) == 0
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", ["-c", "SELECT 1"]) == 0
    assert capsys.readouterr().err == ""
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=True) == 0
    assert capsys.readouterr().err == shell_cmd.DSQL_TERMINAL + "\n"


def test_the_line_is_one_line_within_76_cells_and_read_write_is_bold(capsys: Any) -> None:
    """Its sentences were wrapped over up to 6 lines (V2-16); now one line, never wrapped, with no
    endpoint: a 74-character host is not on it."""
    from dsql_fallback_replicator.cli.output import cells

    host = "dfr-example-fallback.cluster-cabcdefghijk.ap-northeast-2.rds.amazonaws.com"
    assert len(host) == 74
    lines = []
    for freeze in (FROZEN, shell_cmd.NOT_FROZEN, None):
        for engine in ("aurora-postgresql", "aurora-mysql"):
            for cfg in (_cfg(engine), _cfg(engine, host=host), _cfg(engine, host=host, clone_of="source")):
                lines.append(shell_cmd.target_shell(cfg, [], resolver=_Resolver(), environ={}, freeze=freeze,
                                                    write=True).line)
        for kw in ({"write": True}, {"terminal": True}):
            lines.append(shell_cmd.dsql_shell(_cfg("aurora-postgresql", host=host), [], session_factory=_dsql_session,
                                              environ={}, freeze=freeze, **kw).line)
    for line in lines:
        assert "\n" not in line and cells(line) <= 76 and line.startswith("read-write on "), line
        assert host not in line and "TLS" not in line and "pgadmin" not in line and "--write" not in line, line
    assert "read-write on the clone dfr-example-fallback: replication writes here too" in lines
    shell_cmd.say_line(lines[0], color=True)
    shell_cmd.say_line("")
    assert capsys.readouterr().err == "\x1b[1mread-write\x1b[0m" + lines[0][len("read-write"):] + "\n"


# --------------------------------------------------------------------------- read-only settings and --write (S22, S23)

class _Run:
    """What run_shell started, with no client, credential, token or freeze read of its own."""

    def __init__(self) -> None:
        self.clients: list[shell_cmd.Shell] = []
        self.freezes = 0
        self.modes: list[Optional[str]] = []


@pytest.fixture
def offline(monkeypatch: Any) -> _Run:
    from dsql_fallback_replicator import readonly

    run = _Run()
    target_shell, dsql_shell = shell_cmd.target_shell, shell_cmd.dsql_shell
    monkeypatch.setattr(shell_cmd, "target_shell", lambda cfg, extra, **kw: target_shell(
        cfg, extra, resolver=_Resolver(), environ={"PATH": "/usr/bin"}, **kw))
    monkeypatch.setattr(shell_cmd, "dsql_shell", lambda cfg, extra, **kw: dsql_shell(
        cfg, extra, session_factory=_dsql_session, environ={"PATH": "/usr/bin"}, **kw))
    monkeypatch.setattr(shell_cmd, "find_mysql_client", lambda path: shell_cmd.MysqlClient())
    monkeypatch.setattr("shutil.which", lambda name, path=None: f"/usr/bin/{name}")

    def freeze(cfg: Any) -> shell_cmd.Freeze:
        run.freezes += 1
        return shell_cmd.NOT_FROZEN

    def client(shell: shell_cmd.Shell) -> int:
        run.clients.append(shell)
        run.modes.append(readonly.active())
        return 0

    monkeypatch.setattr(shell_cmd, "read_freeze", freeze)
    monkeypatch.setattr(shell_cmd, "run_client", client)
    return run


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


BEGIN, END = shell_cmd.DSQL_BEGIN, shell_cmd.DSQL_END


def test_psql_gets_dash_x_in_both_modes(offline: _Run) -> None:
    """A ~/.psqlrc ran before the session (O2 A9): it could lift default_transaction_read_only or write."""
    for which, write in (("target", False), ("target", True), ("dsql", False), ("dsql", True)):
        assert shell_cmd.run_shell(_cfg("aurora-postgresql"), which, [], write=write, terminal=True) == 0
        assert offline.clients[-1].argv[:2] == ["psql", "-X"], (which, write)
    assert "default_transaction_read_only=on" in offline.clients[0].env["PGOPTIONS"]
    assert "default_transaction_read_only" not in offline.clients[1].env["PGOPTIONS"]


def test_the_mysql_target_holds_the_read_only_setting_once(offline: _Run) -> None:
    assert shell_cmd.run_shell(_cfg("aurora-mysql"), "target", ["-c", "SELECT 1"]) == 0
    argv = offline.clients[-1].argv
    assert [word for word in argv if word.startswith("--init-command")] == [shell_cmd.READ_ONLY_MYSQL]
    with pytest.raises(ReplicatorError, match="read-only setting") as refused:
        shell_cmd.run_shell(_cfg("aurora-mysql"), "target", ["--init-command=SET NAMES utf8mb4"])
    assert int(refused.value.exit_code) == 2 and len(offline.clients) == 1          # no client started


@pytest.mark.parametrize(("words", "terminal", "expected"), [
    (["-c", "SELECT 1"], False, [*BEGIN, "-c", "SELECT 1", *END]),
    (["-c", "SELECT 1"], True, [*BEGIN, "-c", "SELECT 1", *END]),            # -c in a terminal: wrapped too
    (["-f", "q.sql"], False, [*BEGIN, "-f", "q.sql", *END]),
    (["-fq.sql"], False, [*BEGIN, "-fq.sql", *END]),
    (["--file", "q.sql"], False, [*BEGIN, "--file", "q.sql", *END]),
    (["--command=SELECT 1"], False, [*BEGIN, "--command=SELECT 1", *END]),
    (["--comm", "SELECT 1"], False, [*BEGIN, "--comm", "SELECT 1", *END]),   # getopt_long takes a prefix
    (["-tAc", "SELECT 1"], False, [*BEGIN, "-tAc", "SELECT 1", *END]),
    (["-t", "-c", "SELECT 1", "-A", "-f", "q.sql", "-x"], False,
     ["-t", *BEGIN, "-c", "SELECT 1", "-A", "-f", "q.sql", *END, "-x"]),      # the order kept, around them all
    ([], False, [*BEGIN, "-f", "-", *END]),                                  # standard input
    (["-t"], False, ["-t", *BEGIN, "-f", "-", *END]),
    (["-o", "-c"], False, ["-o", "-c", *BEGIN, "-f", "-", *END]),            # -o's value, not a -c
    (["-v", "x=1", "--", "x"], False, ["-v", "x=1", *BEGIN, "-f", "-", *END, "--", "x"]),
    ([], True, []),                                                          # a terminal: nothing to wrap
    (["-t"], True, ["-t"]),
])
def test_dsqls_input_runs_inside_begin_read_only(words: list[str], terminal: bool, expected: list[str]) -> None:
    """DSQL took whatever the read-only shell was given and committed it (O2 A8): it has no
    session-level setting, so -c, -f and standard input run in one read-only transaction."""
    shell = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), words, session_factory=_dsql_session, environ={},
                                 terminal=terminal)
    assert shell.argv[:2] == ["psql", "-X"] and shell.argv[3:] == expected
    assert BEGIN == ["-v", "ON_ERROR_STOP=1", "-v", "QUIET=on", "-c", "BEGIN READ ONLY", "-c", "\\set QUIET off"]
    assert END == ["-c", "\\set QUIET on", "-c", "ROLLBACK"]          # their tags quiet, the SQL's not (P-28)


def test_a_dsql_terminal_is_not_wrapped_and_says_so(offline: _Run, capsys: Any) -> None:
    """G12-11: said first, in one line, with no command and no --write; its line claims nothing a
    freeze read would have to back, so none is made."""
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=True) == 0
    assert offline.clients[-1].argv[3:] == [] and offline.freezes == 0
    assert capsys.readouterr() == ("", "read-write on DSQL: a terminal session is not read-only (-c and -f are)\n")
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=False) == 0
    assert offline.clients[-1].argv[3:] == [*BEGIN, "-f", "-", *END] and offline.freezes == 0
    assert capsys.readouterr() == ("", "")                     # guarded: dfr says nothing before the client


@pytest.mark.parametrize("words", [["-1", "-f", "q.sql"], ["--single-transaction", "-c", "SELECT 1"],
                                   ["--single-t", "-c", "SELECT 1"], ["-X1c", "SELECT 1"], ["-1"]])
def test_dash_1_is_refused_on_read_only_dsql(offline: _Run, words: list[str]) -> None:
    """psql's -1 opens a read-write transaction of its own around the input, and commits it."""
    with pytest.raises(ReplicatorError, match="-1 does not go with the read-only dsql shell") as refused:
        shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", words, terminal=False)
    assert int(refused.value.exit_code) == 2
    assert problems(refused.value.commands, known_placeholders=[YOUR_SQL], tolerate=FIXES) == []
    assert format_error(refused.value) == ("error: -1 does not go with the read-only dsql shell\n\n"
                                           "next: [host] leave -1 out:\n    dfr shell dsql -c '<your SQL>'")
    assert offline.clients == [] and offline.freezes == 0                    # before the freeze and the token
    # Read-write, it is psql's own.
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", ["--write", "--yes", *words]) == 0
    assert offline.clients[-1].argv[3:] == words


def test_dash_1_is_refused_before_a_token_is_made() -> None:
    def no_token(region_name: str) -> Any:
        raise AssertionError("a token was made")

    for terminal in (False, True):
        with pytest.raises(ReplicatorError, match="-1 does not go"):
            shell_cmd.dsql_shell(_cfg("aurora-postgresql"), ["-1"], session_factory=no_token, environ={},
                                 terminal=terminal)


def test_a_token_dsql_cannot_make_says_why_on_the_screen_in_one_short_line_1() -> None:
    """shells F3: line 1 held the DSQL endpoint and wrapped, and the cause (botocore's message)
    was only in the why, which neither the screen nor a view's record keeps. Now line 1 is short
    and the cause is a ✗ row under it."""
    from botocore.exceptions import NoCredentialsError

    from dsql_fallback_replicator.cli.output import cells
    from dsql_fallback_replicator.runnable import config_show

    class Client:
        def generate_db_connect_admin_auth_token(self, **kw: Any) -> str:
            raise NoCredentialsError()

    class Session:
        def __init__(self, region_name: str) -> None:
            self.region = region_name

        def client(self, name: str) -> Client:
            assert name == "dsql"
            return Client()

    with pytest.raises(ReplicatorError) as failed:
        shell_cmd.dsql_shell(_cfg("aurora-postgresql"), ["-c", "SELECT 1"], session_factory=Session,
                             environ={"PATH": "/usr/bin"})
    lines = format_error(failed.value).splitlines()
    assert lines[:2] == ["error: cannot create an IAM token for DSQL", "  ✗ Unable to locate credentials"], lines
    assert all(cells(line) <= 76 for line in lines), lines
    assert "dsql.ap-northeast-2.on.aws" not in "\n".join(lines)
    assert [c.text for c in failed.value.commands] == [config_show("source.region").text]


def test_no_read_only_shell_prints_a_line_and_help_says_it_is_not_a_security_boundary() -> None:
    """U2: the settings guard against mistakes; a deliberate SET can lift them. dfr shell --help
    and the runbook say so (G12-01); a read-only shell prints nothing before the client's output,
    and no line of its own ends on a write command (the 2026-12-18 approval: the read-only banners
    went from the screen)."""
    from dsql_fallback_replicator.cli.main import build_parser

    class Iam(_Resolver):
        def resolve(self, creds: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
            return ResolvedCredentials("dfr_iam", "token", iam=True)

    lines = [shell_cmd.target_shell(_cfg(engine, **port), words, resolver=resolver, environ={}, mysql=client).line
             for engine in ("aurora-postgresql", "aurora-mysql") for resolver in (_Resolver(), Iam())
             for client in (shell_cmd.MysqlClient("mariadb", "mariadb"), shell_cmd.MysqlClient("mysql", "mysql"))
             for port in ({}, {"port": 6543}) for words in ([], ["-c", "SELECT 1"])]
    for words, terminal in ((["-c", "SELECT 1"], True), (["-f", "q.sql"], False), ([], False),
                            (["-c", "SELECT 1", "-f", "q.sql"], False)):
        for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None):
            lines.append(shell_cmd.dsql_shell(_cfg("aurora-postgresql"), words, session_factory=_dsql_session,
                                              environ={}, freeze=freeze, terminal=terminal).line)
    assert lines and set(lines) == {""}
    parser = build_parser()
    choices = parser._subparsers._group_actions[0].choices      # type: ignore[union-attr]
    shell = next(action for action in choices.values() if action.prog.endswith(" shell"))
    said = " ".join(shell.format_help().split())
    assert "BEGIN READ ONLY on DSQL (a guard against mistakes, not a security boundary)" in said, said


LINE_SHAPE = re.compile(r"read-write on (DSQL|the clone( \S+)?|the database \S+|the target)"
                        r"(, the application's database: writes replicate|: .+)?")


def test_the_lines_have_one_shape() -> None:
    """Re-test Q-67 gave the read-only banners one shape; now only a session a write can reach has
    a line, in one shape: read-write, where, and what a write there does, when that is known. No
    account, endpoint, TLS mode or command (G12-02, G12-08, G12-11, G12-12)."""
    lines = [shell_cmd.target_shell(_cfg(engine, **target), [], resolver=_Resolver(), environ={}, write=True,
                                    freeze=freeze).line
             for engine in ("aurora-postgresql", "aurora-mysql") for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None)
             for target in ({}, {"host": CLONE_HOST, "clone_of": "source-seoul-auroramysql"})]
    lines += [shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session, environ={},
                                   freeze=freeze, **kw).line
              for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None) for kw in ({"write": True}, {"terminal": True})]
    assert len(lines) == 18
    for line in lines:
        assert LINE_SHAPE.fullmatch(line), line
        assert "dfr shell" not in line and ".rds.amazonaws.com" not in line and ".on.aws" not in line, line
    assert sorted(set(lines)) == sorted({
        "read-write on DSQL", "read-write on DSQL, the application's database: writes replicate",
        "read-write on DSQL: a write here stays in DSQL (replication is frozen)", shell_cmd.DSQL_TERMINAL,
        "read-write on the target", "read-write on the target: replication writes here too",
        "read-write on the target: the application's database", "read-write on the clone dfr-handson-fallback",
        "read-write on the clone dfr-handson-fallback: replication writes here too",
        "read-write on the clone dfr-handson-fallback: the application's database"})


def test_write_drops_the_read_only_settings(offline: _Run) -> None:
    for engine, which in (("aurora-postgresql", "target"), ("aurora-mysql", "target"), ("aurora-postgresql", "dsql")):
        shell_cmd.run_shell(_cfg(engine), which, ["-c", "UPDATE app.t SET a = 1"], write=True, terminal=False)
        shell = offline.clients[-1]
        assert "default_transaction_read_only" not in shell.env.get("PGOPTIONS", "")
        assert not any(word.startswith("--init-command") for word in shell.argv)
        assert "BEGIN READ ONLY" not in shell.argv and "ROLLBACK" not in shell.argv
        assert shell.line.startswith("read-write on ") and "read-only" not in shell.line and "--write" not in shell.line
    assert offline.modes == [None, None, None]


@pytest.mark.parametrize(("engine", "which", "words", "line"), [
    ("aurora-postgresql", "target", ["-c", "UPDATE app.t SET a = 1"], "read-write on the target" + REPLICATED),
    ("aurora-mysql", "target", ["-c", "UPDATE app.t SET a = 1"], "read-write on the target" + REPLICATED),
    ("aurora-mysql", "target", ["--execute=UPDATE app.t SET a = 1"], "read-write on the target" + REPLICATED),
    ("aurora-postgresql", "dsql", ["-c", "CREATE INDEX ASYNC i ON app.o (id)"], "read-write on DSQL" + APPLICATIONS),
    ("aurora-postgresql", "dsql", ["-c", "INSERT INTO a.t VALUES (1);\nINSERT INTO a.t VALUES (2)"],
     "read-write on DSQL" + APPLICATIONS),                                              # several lines: G12-07
    ("aurora-postgresql", "dsql", ["-f", "fix.sql"], "read-write on DSQL" + APPLICATIONS),
])
def test_write_in_a_terminal_runs_at_once_after_one_line(offline: _Run, capsys: Any, engine: str, which: str,
                                                         words: list[str], line: str) -> None:
    """G12-06, G12-07: --write is the choice, and its SQL the operator's own: no question, no
    echo of the SQL; the one line says where the write goes and what it does there. A stray Enter
    after a paste (R-05) answers nothing: the input stays the client's."""
    from dsql_fallback_replicator.cli.prompt import gate_for

    out, stdin = _Tty(), _Tty("\n")
    gate = gate_for(yes=False, stdin=stdin, out=out, environ={})
    assert gate.mode == "ask"
    assert shell_cmd.run_shell(_cfg(engine), which, words, write=True, gate=gate, terminal=True) == 0
    assert len(offline.clients) == 1 and offline.freezes == 1
    assert out.getvalue() == "" and stdin.read() == "\n"
    assert capsys.readouterr() == ("", line + "\n")
    assert offline.clients[0].argv[-len(words):] == (shell_cmd.mysql_arguments(words) if engine == "aurora-mysql"
                                                     else words)


def test_write_without_sql_opens_the_session_at_once_after_one_line(offline: _Run, capsys: Any) -> None:
    """G12-08: a read-write session on the target opens at once; an Enter typed before it is the
    client's, not an answer."""
    from dsql_fallback_replicator.cli.prompt import Gate

    out = io.StringIO()
    gate = Gate("ask", stdin=io.StringIO("\n"), out=out)
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", [], write=True, gate=gate, terminal=True) == 0
    assert len(offline.clients) == 1 and out.getvalue() == ""
    assert capsys.readouterr().err == "read-write on the target: replication writes here too\n"
    gate = Gate("ask", stdin=io.StringIO("y\n"), out=io.StringIO())
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], write=True, gate=gate, terminal=True) == 0
    assert len(offline.clients) == 2 and offline.clients[-1].argv[3:] == []
    assert capsys.readouterr().err == "read-write on DSQL, the application's database: writes replicate\n"


# The write line of each side, with the freeze read as not frozen (the offline fixture).
WRITE_LINES = {"target": "read-write on the target: replication writes here too",
               "dsql": "read-write on DSQL, the application's database: writes replicate"}


@pytest.mark.parametrize(("which", "words"), [
    ("target", ["-c", "UPDATE app.t SET a = 1"]), ("target", []), ("dsql", ["-c", "SELECT 1;\nSELECT 2"]),
    ("dsql", ["-f", "fix.sql"])])
def test_write_without_a_terminal_runs_at_once_after_one_line(offline: _Run, monkeypatch: Any, capsys: Any,
                                                              which: str, words: list[str]) -> None:
    """G12-09 as the brief's applied default has it: without a terminal (a script, Session
    Manager) a command that no longer asks just runs, as verify does. --write runs at once after
    its one line, with the freeze read for it, and nothing asked or refused; --yes changes
    nothing. --write given among the shell's words: the same."""
    from dsql_fallback_replicator.cli.prompt import gate_for

    out = io.StringIO()
    gate = gate_for(yes=False, stdin=io.StringIO(""), out=out, environ={})
    assert gate.mode == "preview"
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), which, words, write=True, gate=gate) == 0
    assert len(offline.clients) == 1 and offline.freezes == 1 and out.getvalue() == ""
    assert capsys.readouterr() == ("", WRITE_LINES[which] + "\n")
    if words:
        assert offline.clients[0].argv[-len(words):] == words              # the operator's words, as given
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), which, ["--write", *words], gate=gate) == 0
    assert len(offline.clients) == 2 and offline.freezes == 2 and out.getvalue() == ""
    assert capsys.readouterr() == ("", WRITE_LINES[which] + "\n")


def test_yes_opens_it_read_write_without_a_question(offline: _Run, capsys: Any) -> None:
    from dsql_fallback_replicator.cli.prompt import GO, Gate

    words = ["-c", "UPDATE app.t SET a = 1"]
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", words, write=True, gate=GO) == 0
    # --yes among the tool's leading words goes too, whatever the gate.
    out = io.StringIO()
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", ["--yes", "--write", *words],
                               gate=Gate("preview", stdin=io.StringIO(""), out=out)) == 0
    assert len(offline.clients) == 2 and out.getvalue() == ""
    assert all(shell.argv[-2:] == words for shell in offline.clients)
    # G12-02: the line on stderr before the client, nothing on stdout.
    assert capsys.readouterr() == ("", "read-write on the target: replication writes here too\n" * 2)


def test_dsql_write_parses() -> None:
    """P0 refused dfr shell dsql --write: DSQL was read-write without it."""
    args = parse_args(["c.yaml", "shell", "dsql", "--write", "--yes", "-c", "CREATE INDEX ASYNC i ON a.t (c)"])
    assert args.which == "dsql" and args.write and args.yes and args.rest == ["-c", "CREATE INDEX ASYNC i ON a.t (c)"]
    assert parse_args(["c.yaml", "shell", "dsql", "--write"]).write
    # And the shell takes it: P0's client_arguments refused --write on dsql.
    for rest in (["--write", "--yes", "-c", "x"], ["--yes", "--write", "-c", "x"]):
        assert shell_cmd.client_arguments(rest, "dsql") == shell_cmd.ClientWords(True, True, ["-c", "x"])


def test_dsql_write_runs_through_the_cli(tmp_path: Any, monkeypatch: Any, offline: _Run) -> None:
    """dfr shell dsql --write --yes opens DSQL read-write, outside the read-only mode: no BEGIN READ ONLY."""
    import copy
    import sys

    import yaml

    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.main import main

    from .conftest import _MINIMAL

    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": str(tmp_path / "activity.log")}
    data["source"]["database_role"] = "admin"                 # the fake session makes admin tokens
    config = tmp_path / "config.yaml"
    config.write_text(yaml.safe_dump(data))
    monkeypatch.setattr(sys, "stdin", io.StringIO(""))
    sql = "CREATE INDEX ASYNC i ON app.o (id)"
    try:
        assert main([str(config), "shell", "dsql", "--write", "--yes", "-c", sql]) == 0
        assert main([str(config), "shell", "dsql", "-c", "SELECT 1"]) == 0
    finally:
        activity.configure(activity.DEFAULT_PATH, False)
        activity._notes.clear()
    written, read = offline.clients
    assert written.argv[3:] == ["-c", sql] and read.argv[3:] == [*BEGIN, "-c", "SELECT 1", *END]
    assert offline.modes == [None, "shell dsql"]


@pytest.mark.parametrize("words", [["-c"], ["-t", "--command"], ["-f"], ["-tf"]])
def test_a_dsql_input_option_without_its_value_is_refused(words: list[str]) -> None:
    """Wrapped, psql would take DSQL_END's -c for the value and ROLLBACK for a positional name."""
    with pytest.raises(ReplicatorError, match="needs") as refused:
        shell_cmd.dsql_read_only(words, terminal=False)
    assert int(refused.value.exit_code) == 2
    assert problems(refused.value.commands, known_placeholders=[YOUR_SQL], tolerate=FIXES) == []
    assert [c.text for c in refused.value.commands] in (["dfr shell dsql -c '<your SQL>'"],
                                                        ["dfr shell dsql -f query.sql"])


@pytest.mark.parametrize(("words", "expected"), [
    (["-c", "SELECT 1"], [("command", "SELECT 1")]),
    (["-tAc", "SELECT 1"], [("t", None), ("A", None), ("command", "SELECT 1")]),
    (["-cSELECT 1", "-fq.sql"], [("command", "SELECT 1"), ("file", "q.sql")]),
    (["--file=q.sql", "--single-transaction"], [("file", "q.sql"), ("single-transaction", None)]),
    (["--fil", "q.sql", "--single-tr"], [("file", "q.sql"), ("single-transaction", None)]),
    (["-o", "-c", "-v", "-f"], [("o", "-c"), ("v", "-f")]),
    (["dbname", "-c", "x", "--", "-c", "y"], [("command", "x")]),
    (["-c"], [("command", None)]),
])
def test_psqls_options_are_read_as_its_getopt_reads_them(words: list[str], expected: list[Any]) -> None:
    assert [(o.name, o.value) for o in shell_cmd.psql_options(words)] == expected


def test_the_cli_runs_a_write_without_a_terminal_and_guards_a_read(tmp_path: Any, monkeypatch: Any,
                                                                   capsys: Any, offline: _Run) -> None:
    """Through main: --write without a terminal runs at once after its one line (G12-09, the
    brief's applied default), outside the read-only mode, with --yes or without it; a read-only
    shell runs in the read-only mode (S2) and says nothing of its own. Each is one line in the
    activity log (a view)."""
    import copy
    import sys

    import yaml

    from dsql_fallback_replicator import activity
    from dsql_fallback_replicator.cli.main import main

    from .conftest import _MINIMAL

    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": str(tmp_path / "activity.log")}
    config = tmp_path / "config.yaml"
    config.write_text(yaml.safe_dump(data))
    monkeypatch.setattr(sys, "stdin", io.StringIO(""))
    try:
        assert main([str(config), "shell", "target", "--write", "-c", "UPDATE app.t SET a = 1"]) == 0
        assert len(offline.clients) == 1
        assert capsys.readouterr() == ("", "read-write on the target: replication writes here too\n")
        assert main([str(config), "shell", "target", "--write", "--yes", "-c", "UPDATE app.t SET a = 1"]) == 0
        assert capsys.readouterr() == ("", "read-write on the target: replication writes here too\n")
        assert main([str(config), "shell", "target", "-c", "SELECT 1"]) == 0
        assert capsys.readouterr() == ("", "")
    finally:
        activity.configure(activity.DEFAULT_PATH, False)
        activity._notes.clear()
    written, written_yes, read = offline.clients
    assert "default_transaction_read_only" not in written.env["PGOPTIONS"]
    assert "default_transaction_read_only" not in written_yes.env["PGOPTIONS"]
    assert "default_transaction_read_only=on" in read.env["PGOPTIONS"]
    assert offline.modes == [None, None, "shell target"]
    records = (tmp_path / "activity.log").read_text().splitlines()
    assert len(records) == 3, records                           # one line each: the shell keeps no rendering
    assert " exit 0 " in records[0] and "error" not in records[0]
    assert "UPDATE app.t SET a = 1" in records[0] and "previewed" not in records[0]
    assert " exit 0 " in records[1] and " exit 0 " in records[2] and "error" not in records[1] + records[2]
