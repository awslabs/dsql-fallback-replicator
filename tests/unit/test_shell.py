# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr shell``: the SQL client on the target or on DSQL as the replicator connects. Looking at
the target took the password out of the secret by hand, the CA bundle's path in the package and a
connection string of ten words (the hands-on test, 2026-12-01)."""

from __future__ import annotations

import io
import re
from datetime import datetime, timedelta, timezone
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
    assert "s3cret" not in " ".join(shell.argv) + shell.banner        # on no command line, in no output
    assert resolver.asked[0][1:] == ("app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com", 5432,
                                     "ap-northeast-2")
    assert shell.banner.startswith("dfr shell target: read-only, as pgadmin on app-fallback")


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
    assert "if psql cannot reconnect, leave and run dfr shell dsql again." in shell.banner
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
    assert "install.sh" in (refused.value.why or "")
    assert format_error(refused.value).endswith(f"  next: install it:\n    {command}")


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
    assert "To write (it asks first):\n    dfr shell target --write\n" in shell.banner
    written = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={}, write=True)
    assert written.env["PGOPTIONS"] == "-c TimeZone=UTC" and written.argv[:2] == ["psql", "-X"]
    assert "dfr shell target: read-write, as pgadmin" in written.banner and "read-only" not in written.banner


def test_the_mysql_target_is_read_only_unless_write() -> None:
    shell = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={})
    assert "--init-command=SET SESSION TRANSACTION READ ONLY" in shell.argv and "read-only" in shell.banner
    written = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={}, write=True)
    assert not any(word.startswith("--init-command") for word in written.argv)


def test_the_dsql_shell_in_a_terminal_says_nothing_guards_it() -> None:
    """Aurora DSQL refuses default_transaction_read_only (not among its session parameters): a
    terminal session has no read-only setting, and its banner says so first."""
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
    assert ("Aurora DSQL has no read-only session setting: in a terminal nothing here stops a write."
            in shell.banner)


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
    assert problems(refused.value.commands) == []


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


def test_an_iam_token_on_the_target_says_it_lasts_15_minutes() -> None:
    class Iam(_Resolver):
        def resolve(self, creds: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
            return ResolvedCredentials("dfr_iam", "token", iam=True)

    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=Iam(), environ={})
    assert "The IAM token lasts 15 minutes" in shell.banner and "run dfr shell target again." in shell.banner
    assert "IAM token" not in shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(),
                                                     environ={}).banner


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
    assert [c.text for c in refused.value.commands] == ["dfr shell target --write -c 'SELECT 1'"]
    assert shell_cmd.client_arguments(["--write", "-c", "SELECT 1"]) == (True, False, ["-c", "SELECT 1"])
    assert shell_cmd.client_arguments(["-c", "x", "--", "--write"]) == (False, False, ["-c", "x", "--", "--write"])


def test_write_after_the_clients_words_on_dsql_goes_right_after_dsql() -> None:
    """dfr shell dsql takes --write now (S23): P0 refused it, since DSQL was read-write without it."""
    with pytest.raises(ReplicatorError, match="--write goes right after dsql") as refused:
        shell_cmd.client_arguments(["-c", "SELECT 1", "--write"], "dsql")
    assert int(refused.value.exit_code) == 2 and [c.text for c in refused.value.commands] == [
        "dfr shell dsql --write -c 'SELECT 1'"]
    assert problems(refused.value.commands) == []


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


# --------------------------------------------------------------------------- the banners after a freeze (H32)

def _dsql_session(region_name: str) -> Any:
    class Client:
        def generate_db_connect_admin_auth_token(self, **kw: Any) -> str:
            return "token"

    return type("Session", (), {"client": lambda self, name: Client()})()


ROLLBACK_AT = datetime(2026, 12, 2, 5, 19, 48, tzinfo=timezone.utc)
FROZEN = shell_cmd.Freeze(True, ROLLBACK_AT)
REPLICATED = ("The target is the replicator's: a write to a replicated table is overwritten by the next change "
              "from DSQL, or holds replication up.")
APPLICATIONS = "This is the application's database now: a write here replicates to the target like the application's."


def test_the_target_banner_on_a_frozen_target_says_nothing_overwrites_a_write() -> None:
    """After the freeze the banner still said a write is overwritten by the next change from DSQL."""
    shell = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={}, write=True,
                                   freeze=FROZEN)
    line = shell_cmd.target_write_line(FROZEN, now=ROLLBACK_AT + timedelta(hours=1))
    assert line == ("Replication is frozen (rollback at 05:19 UTC): this is the application's database, and "
                    "nothing overwrites a write.\n")
    assert REPLICATED not in shell.banner and "Replication is frozen (rollback at " in shell.banner
    # Another day: the date too.
    assert "(rollback at 2026-12-02 05:19 UTC)" in shell_cmd.target_write_line(
        FROZEN, now=ROLLBACK_AT + timedelta(days=2))


def test_the_dsql_banner_after_a_freeze_says_a_write_stays_in_dsql() -> None:
    """After the freeze the DSQL banner still said a write replicates to the target."""
    for kw in ({"write": True}, {"terminal": True}):            # the sessions a write can reach
        shell = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session, environ={},
                                     freeze=FROZEN, **kw)
        assert "Replication is frozen: a write here stays in DSQL and no longer reaches the target." in shell.banner
        assert APPLICATIONS not in shell.banner


def test_not_frozen_the_banners_are_todays_and_unknown_says_neither() -> None:
    for freeze, target, dsql in ((shell_cmd.NOT_FROZEN, True, True), (None, False, False)):
        banner = shell_cmd.target_shell(_cfg("aurora-mysql"), [], resolver=_Resolver(), environ={}, write=True,
                                        freeze=freeze).banner
        assert (REPLICATED in banner) is target and "frozen" not in banner
        banner = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), [], session_factory=_dsql_session, environ={},
                                      freeze=freeze, terminal=True).banner
        assert (APPLICATIONS in banner) is dsql and "frozen" not in banner
        assert "Aurora DSQL has no read-only session setting" in banner


def test_a_guarded_session_says_nothing_of_what_a_write_does() -> None:
    """The read-only target and DSQL's wrapped input refuse a write: the banner names the guard,
    not what a write would do (and run_shell does not read the freeze for it)."""
    for freeze in (shell_cmd.NOT_FROZEN, FROZEN):
        banner = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={},
                                        freeze=freeze).banner
        assert REPLICATED not in banner and "frozen" not in banner
        banner = shell_cmd.dsql_shell(_cfg("aurora-postgresql"), ["-c", "SELECT 1"], session_factory=_dsql_session,
                                      environ={}, freeze=freeze).banner
        assert APPLICATIONS not in banner and "frozen" not in banner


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


def test_the_shell_reads_the_freeze_for_its_banner(monkeypatch: Any, capsys: Any) -> None:
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: FROZEN)
    monkeypatch.setattr(shell_cmd, "run_client", lambda shell: 0)
    monkeypatch.setattr("shutil.which", lambda name, path=None: f"/usr/bin/{name}")    # psql is installed
    monkeypatch.setattr(shell_cmd, "dsql_shell", lambda cfg, extra, **kw: shell_cmd.Shell(
        ["psql"], {"PATH": "/usr/bin"}, shell_cmd.dsql_write_line(kw["freeze"])))
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=True) == 0
    # Printed wrapped at 76 columns, as other prose (S27).
    assert capsys.readouterr().err == ("Replication is frozen: a write here stays in DSQL and no longer reaches the\n"
                                       "target.\n")
    # Input inside BEGIN READ ONLY: no write reaches DSQL, and the freeze is not read for the banner.
    monkeypatch.setattr(shell_cmd, "read_freeze", lambda cfg: pytest.fail("the freeze was read"))
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", ["-c", "SELECT 1"], terminal=True) == 0
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=False) == 0


def test_the_banner_is_printed_wrapped_at_76_columns_with_its_command_whole(monkeypatch: Any) -> None:
    """Its sentences were single lines of up to 160 columns; the --write command stays one line."""
    for freeze in (FROZEN, shell_cmd.NOT_FROZEN, None):
        for write in (False, True):
            banner = shell_cmd.target_shell(_cfg("aurora-postgresql"), [], resolver=_Resolver(), environ={},
                                            freeze=freeze, write=write).banner
            printed = shell_cmd.wrapped(banner)
            assert max(len(line) for line in printed.splitlines()) <= 76, printed
            assert ("\n    dfr shell target --write\n" in printed) is not write
            assert " ".join(printed.split()) == " ".join(banner.split())
    assert shell_cmd.wrapped("") == ""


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
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=True) == 0
    assert offline.clients[-1].argv[3:] == [] and offline.freezes == 1       # a write can reach it: H32's line
    said = " ".join(capsys.readouterr().err.split())
    assert "in a terminal nothing here stops a write" in said and "not a security boundary" in said
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], terminal=False) == 0
    assert offline.clients[-1].argv[3:] == [*BEGIN, "-f", "-", *END] and offline.freezes == 1
    said = " ".join(capsys.readouterr().err.split())
    assert "The SQL runs inside BEGIN READ ONLY around standard input" in said


@pytest.mark.parametrize("words", [["-1", "-f", "q.sql"], ["--single-transaction", "-c", "SELECT 1"],
                                   ["--single-t", "-c", "SELECT 1"], ["-X1c", "SELECT 1"], ["-1"]])
def test_dash_1_is_refused_on_read_only_dsql(offline: _Run, words: list[str]) -> None:
    """psql's -1 opens a read-write transaction of its own around the input, and commits it."""
    with pytest.raises(ReplicatorError, match="-1 does not go with the read-only dsql shell") as refused:
        shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", words, terminal=False)
    assert int(refused.value.exit_code) == 2 and problems(refused.value.commands) == []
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


def _read_only_banners() -> list[str]:
    class Iam(_Resolver):
        def resolve(self, creds: Any, *, host: str, port: int, region: str) -> ResolvedCredentials:
            return ResolvedCredentials("dfr_iam", "token", iam=True)

    banners = [shell_cmd.target_shell(_cfg(engine), [], resolver=resolver, environ={}, mysql=client).banner
               for engine in ("aurora-postgresql", "aurora-mysql") for resolver in (_Resolver(), Iam())
               for client in (shell_cmd.MysqlClient("mariadb", "mariadb"), shell_cmd.MysqlClient("mysql", "mysql"))]
    banners.append(shell_cmd.target_shell(_cfg("aurora-postgresql", port=6543), [], resolver=_Resolver(),
                                          environ={}).banner)
    for words, terminal in (([], True), (["-c", "SELECT 1"], True), (["-f", "q.sql"], False), ([], False),
                            (["-c", "SELECT 1", "-f", "q.sql"], False)):
        for freeze in (shell_cmd.NOT_FROZEN, FROZEN, None):
            banners.append(shell_cmd.dsql_shell(_cfg("aurora-postgresql"), words, session_factory=_dsql_session,
                                                environ={}, freeze=freeze, terminal=terminal).banner)
    return banners


def test_every_read_only_banner_fits_76_columns_and_says_it_is_not_a_security_boundary() -> None:
    """U2: the settings guard against mistakes; a deliberate SET can lift them. The banner says so."""
    banners = _read_only_banners()
    for banner in banners:
        printed = shell_cmd.wrapped(banner)
        assert max(len(line) for line in printed.splitlines()) <= 76, printed
        assert "not a security boundary" in " ".join(printed.split()), printed
        # The way out of the guard; a terminal DSQL session has none to leave, and shows the way into it.
        assert any(f"\n    {way}\n" in printed for way in (
            "dfr shell target --write", "dfr shell dsql --write", "dfr shell dsql -c 'SELECT 1'")), printed
    assert " ".join(shell_cmd.wrapped(banners[0]).split()) == (
        "dfr shell target: read-only, as pgadmin on app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com "
        "(TLS verify-full). The session sets default_transaction_read_only=on: it guards against mistakes; it is "
        "not a security boundary: a deliberate SET ... can still write. To write (it asks first): "
        "dfr shell target --write")
    assert banners[4].startswith("dfr shell target: read-only, as ")
    assert "The session runs SET SESSION TRANSACTION READ ONLY: it guards" in " ".join(banners[4].split())
    assert " on app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com:6543 (TLS" in banners[8]


READ_ONLY_SHAPE = re.compile(r"dfr shell (target|dsql): read-only, as \S+ on \S+ \(TLS [^)]+\)\. .+: it guards against "
                             r"mistakes; it is not a security boundary: .+ can still write\. To write \(it asks first\):")


def test_the_read_only_banners_have_one_shape() -> None:
    """Re-test Q-67: the target's and DSQL's read-only banners were three shapes ("read-only
    transaction (…)" first on DSQL, "To change data or schema" on the target, "To write on
    purpose" on its own line). Now one: where, how it is held, what can still write, then the
    command to write, which asks first. A DSQL terminal (not guarded) and the write banners keep
    their own. With a 74-character host no line is ``on`` alone, and every line fits 76."""
    guarded = [banner for banner in _read_only_banners() if "nothing here stops a write" not in banner]
    assert len(guarded) == 9 + 3 * 4
    for banner in guarded:
        prose, _, command = shell_cmd.wrapped(banner).partition("\n    dfr shell ")
        side = READ_ONLY_SHAPE.fullmatch(" ".join(prose.split()))
        assert side is not None, banner
        assert command.startswith(f"{side.group(1)} --write\n"), banner
    host = "dfr-example-fallback.cluster-cabcdefghijk.ap-northeast-2.rds.amazonaws.com"
    assert len(host) == 74
    printed = [shell_cmd.wrapped(shell_cmd.target_shell(_cfg(engine, host=host), [], resolver=_Resolver(),
                                                        environ={}).banner)
               for engine in ("aurora-postgresql", "aurora-mysql")]
    printed += [shell_cmd.wrapped(shell_cmd._read_only("dsql", f"as admin on {host} (TLS verify-full).",
                                                       f"The SQL runs inside BEGIN READ ONLY around {what}",
                                                       "a COMMIT in the SQL"))
                for what in ("-c", "-f", "-c and -f", "standard input")]
    for text in printed:
        lines = text.splitlines()
        assert all(len(line) <= 76 and line.strip() != "on" for line in lines), text
        assert len(lines) == 6, text
    # "To write (it asks first):" whole on its line: it left "asks first):" alone (the review, UX-11).
    for text in [*printed, *(shell_cmd.wrapped(banner) for banner in guarded)]:
        assert any(shell_cmd.TO_WRITE in line for line in text.splitlines()) and "\x1f" not in text, text


def test_write_drops_the_read_only_settings(offline: _Run) -> None:
    for engine, which in (("aurora-postgresql", "target"), ("aurora-mysql", "target"), ("aurora-postgresql", "dsql")):
        shell_cmd.run_shell(_cfg(engine), which, ["-c", "UPDATE app.t SET a = 1"], write=True, terminal=False)
        shell = offline.clients[-1]
        assert "default_transaction_read_only" not in shell.env.get("PGOPTIONS", "")
        assert not any(word.startswith("--init-command") for word in shell.argv)
        assert "BEGIN READ ONLY" not in shell.argv and "ROLLBACK" not in shell.argv
        assert "read-only" not in shell.banner and "--write" not in shell.banner
    assert offline.modes == [None, None, None]


@pytest.mark.parametrize(("engine", "which", "words", "run"), [
    ("aurora-postgresql", "target", ["-c", "UPDATE app.t SET a = 1"], "would run: UPDATE app.t SET a = 1"),
    ("aurora-mysql", "target", ["-c", "UPDATE app.t SET a = 1"], "would run: UPDATE app.t SET a = 1"),
    ("aurora-mysql", "target", ["--execute=UPDATE app.t SET a = 1"], "would run: UPDATE app.t SET a = 1"),
    ("aurora-postgresql", "dsql", ["-c", "CREATE INDEX ASYNC i ON app.o (id)"],
     "would run: CREATE INDEX ASYNC i ON app.o (id)"),
    ("aurora-postgresql", "dsql", ["-f", "fix.sql"], "would run the file fix.sql"),
])
def test_write_asks_in_a_terminal_with_the_sql_shown(offline: _Run, engine: str, which: str, words: list[str],
                                                     run: str) -> None:
    """S23: the one command that writes whatever the operator types asks first."""
    from dsql_fallback_replicator.cli.prompt import gate_for

    out = _Tty()
    gate = gate_for(yes=False, stdin=_Tty("yes\n"), out=out, environ={})
    assert gate.mode == "ask"
    assert shell_cmd.run_shell(_cfg(engine), which, words, write=True, gate=gate, terminal=True) == 0
    assert len(offline.clients) == 1 and offline.freezes == 1
    shown = out.getvalue()
    assert f"dfr shell {which}: read-write, as " in shown
    assert f"\n{run}\n\nType yes to run it: " in shown        # one blank line before the question (V2-04)
    assert max(len(line) for line in shown.splitlines()) <= 76


def test_write_without_sql_asks_to_open_it_and_enter_changes_nothing(offline: _Run) -> None:
    from dsql_fallback_replicator.cli.prompt import Gate

    out = io.StringIO()
    gate = Gate("ask", stdin=io.StringIO("\n"), out=out)
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", [], write=True, gate=gate, terminal=True) == 0
    assert offline.clients == []
    assert out.getvalue().endswith("Type yes to open it read-write: nothing changed: yes was not typed\n")
    gate = Gate("ask", stdin=io.StringIO("y\n"), out=io.StringIO())       # only the word itself
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", [], write=True, gate=gate, terminal=True) == 0
    assert offline.clients == []


def test_write_without_a_terminal_and_without_yes_previews_and_exits_2(offline: _Run, monkeypatch: Any) -> None:
    import dataclasses

    from dsql_fallback_replicator.cli.prompt import Gate, gate_for

    asked: list[Any] = []
    real = shell_cmd.through
    monkeypatch.setattr(shell_cmd, "through", lambda gate, report, ask, **kw: asked.append(ask) or real(
        gate, report, ask, **kw))
    out = io.StringIO()
    gate = gate_for(yes=False, stdin=io.StringIO(""), out=out, environ={})
    words = ["-c", "UPDATE app.t SET a = 1"]
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "target", words, write=True, gate=gate) == 2
    assert offline.clients == []
    shown = out.getvalue()
    assert " ".join(shown.split()).startswith("dry run: nothing changed; dfr shell target: read-write, as pgadmin on ")
    assert "\nwould run: UPDATE app.t SET a = 1\n\nnext: run it, confirmed:\n" in shown      # a blank: R-D
    flagged = asked[-1].with_flag
    assert [c.text for c in flagged] == ['dfr shell target --write --yes -c "UPDATE app.t SET a = 1"']
    assert flagged[0].text in " ".join(shown.replace(" \\\n", " ").split())
    assert problems([dataclasses.replace(c, confirmed=True) for c in flagged]) == []
    # SQL no command line holds: no command, and how to run it confirmed.
    out = io.StringIO()
    gate = Gate("preview", stdin=io.StringIO(""), out=out)
    assert shell_cmd.run_shell(_cfg("aurora-postgresql"), "dsql", ["-c", "SELECT 1;\nSELECT 2"], write=True,
                               gate=gate) == 2
    assert asked[-1].with_flag == () and "--yes right after --write runs it without asking." in out.getvalue()
    assert offline.clients == []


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
    assert "dfr shell target: read-write, as pgadmin" in capsys.readouterr().err      # the banner, on stderr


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
    assert int(refused.value.exit_code) == 2 and problems(refused.value.commands) == []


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


def test_the_cli_previews_a_write_without_a_terminal_and_guards_a_read(tmp_path: Any, monkeypatch: Any,
                                                                     capsys: Any, offline: _Run) -> None:
    """Through main: --write without a terminal exits 2 and starts nothing (S5); --yes opens it
    read-write outside the read-only mode; a read-only shell runs in it (S2)."""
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
        assert main([str(config), "shell", "target", "--write", "-c", "UPDATE app.t SET a = 1"]) == 2
        assert offline.clients == [] and "dry run: nothing changed" in capsys.readouterr().out
        assert main([str(config), "shell", "target", "--write", "--yes", "-c", "UPDATE app.t SET a = 1"]) == 0
        assert main([str(config), "shell", "target", "-c", "SELECT 1"]) == 0
    finally:
        activity.configure(activity.DEFAULT_PATH, False)
        activity._notes.clear()
    written, read = offline.clients
    assert "default_transaction_read_only" not in written.env["PGOPTIONS"]
    assert "default_transaction_read_only=on" in read.env["PGOPTIONS"]
    assert offline.modes == [None, "shell target"]
    assert "previewed" in (tmp_path / "activity.log").read_text().splitlines()[0]
