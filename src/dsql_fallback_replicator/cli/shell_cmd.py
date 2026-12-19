# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``shell``: an SQL shell on the target or on Aurora DSQL, as the replicator connects.

An operator used to put the password from the secret in PGPASSWORD, find the CA bundle in the
package and write a connection string of ten words to look at the target. The shell takes what
the configuration says: the target's host, port, database and account (admin_credentials when
set, else credentials, from the secret, the env file or an IAM token) with its TLS mode and CA
bundle; DSQL's endpoint and role with an IAM token, always verify-full. The password goes to the
client in its environment (PGPASSWORD, MYSQL_PWD), never on its command line.

The client gets a small environment of its own, not the command's: that one can hold the env
file's DFR_* passwords. History is off (PSQL_HISTORY, MYSQL_HISTFILE): the history would build
up in the service's state directory with every literal typed. psql gets -X: no psqlrc runs
before the session.

Read-only unless ``--write`` (S22): the client is opened with read-only session settings, as P0
did. A PostgreSQL target gets default_transaction_read_only=on in PGOPTIONS, a MySQL target
``--init-command=SET SESSION TRANSACTION READ ONLY`` (and no other --init-command: the client
keeps only the last). Aurora DSQL takes no session-level setting, so -c, -f and standard input run
inside ``BEGIN READ ONLY`` … ``ROLLBACK`` (and -1, which opens a transaction of its own, is
refused); a terminal session on DSQL is not guarded, and its line says so first. The settings
guard against mistakes; they are not a security boundary: a deliberate SET (or a COMMIT in DSQL's
input, or a client escape) can still write. ``dfr shell --help`` and the runbook say that, not
the screen. There is no statement runner and no SQL check of the tool's own (U2).

``--write`` (S23) opens the same client without the settings, at once, in a terminal or without
one: typed with the SQL, it is the operator's choice (the 2026-12-18 redesign, G12; without a
terminal a command that no longer asks just runs). ``--yes`` is kept for scripts and changes
nothing.

install.sh installs psql (postgresql17, else postgresql16) unless --no-sql-clients, and the
MariaDB client with --with-mysql-client (mariadb1011). An Oracle MySQL client found instead is
given its own TLS options (--ssl-mode).

Around the client's output dfr prints at most one line, on standard error and before it, and
none after (conventions §7): only a session a write can reach has one. ``--write`` says where the
write goes and what a write there does (H32): ``read-write on DSQL, the application's database:
writes replicate``, ``read-write on the clone <id>: replication writes here too``. It reads the
freeze for that with a short target connection (5 s): after a rollback the target is the
application's database and nothing overwrites a write there, and a write to DSQL stays in DSQL.
When the freeze cannot be read, the line says neither. DSQL's terminal session without --write
says it is not read-only. A read-only shell prints nothing of its own: the read-only banners went
(the user's approval of 2026-12-18), and the shell is a view, whose activity record is its one
line (``activity.VIEWS``).
"""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Literal, NamedTuple, Optional

from .. import calltrace, certs
from ..config.model import ReplicatorConfig, TargetConfig, rds_endpoint
from ..errors import ExitCode, ReplicatorError
from ..runnable import Command, config_show
from .prompt import GO, Gate

# The packages install.sh tries for each client, the newest first, for the not-installed error: one
# command line that tries them in turn, since an older Amazon Linux release has no postgresql17.
PACKAGES = {"psql": ("postgresql17", "postgresql16"), "mysql": ("mariadb1011",)}
PACKAGE = {"mysql": PACKAGES["mysql"][0]}     # its only package, for configure's install line
WHY_MISSING = {
    "psql": "install.sh installs it unless --no-sql-clients was given (postgresql16 where the Amazon Linux "
            "release has no postgresql17)",
    "mysql": "install.sh installs it with --with-mysql-client",
}
# Aurora DSQL ends a connection after an hour; a token good for that hour lets psql reconnect
# within it (the default is 15 minutes). An RDS IAM token (iam_auth on the target) lasts 15 minutes.
DSQL_TOKEN_SECONDS = 3600

# What the client keeps of the command's environment; everything else (DFR_* passwords loaded
# from the env file, AWS variables) stays behind.
KEPT = ("PATH", "HOME", "LANG", "TERM", "PAGER", "LESS")
NO_HISTORY = {"PSQL_HISTORY": "/dev/null", "MYSQL_HISTFILE": "/dev/null"}
READ_ONLY_PG = "-c default_transaction_read_only=on"
READ_ONLY_MYSQL = "--init-command=SET SESSION TRANSACTION READ ONLY"
# DSQL takes no session-level setting: the read-only shell puts its -c, -f and standard input in
# one read-only transaction, and stops at the first error (a failed BEGIN runs nothing after it).
# Its own two statements run quietly (re-test P-28: their BEGIN and ROLLBACK tags read as dfr's
# rollback); only theirs: a global -q would hide the tag of a write that got past the guard.
DSQL_BEGIN = ["-v", "ON_ERROR_STOP=1", "-v", "QUIET=on", "-c", "BEGIN READ ONLY", "-c", "\\set QUIET off"]
DSQL_END = ["-c", "\\set QUIET on", "-c", "ROLLBACK"]
# The one line a session a write can reach gets (conventions §7), and its width: it never wraps.
READ_WRITE = "read-write"
WIDTH = 76
# DSQL's terminal session without --write: nothing can put it inside a transaction (S5), so its
# line says first that it can write, and which inputs are guarded (71 cells).
DSQL_TERMINAL = "read-write on DSQL: a terminal session is not read-only (-c and -f are)"
# What a corrected command holds in place of the operator's SQL: never their SQL echoed back (a
# masked password literal would run wrong, an unmasked one would show), and pasted as it is it
# runs nothing (G12-16).
YOUR_SQL = "'<your SQL>'"

MysqlFlavour = Literal["mariadb", "mysql"]

# How long the line waits for the freeze (H32): a target out of reach must not hold the shell up.
FREEZE_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True)
class Freeze:
    """The rollback freeze as the line reads it; None in its place: it could not be read."""

    frozen: bool
    at: Optional[datetime] = None


NOT_FROZEN = Freeze(False)


@dataclass(frozen=True)
class Shell:
    """The client to start, its environment, and dfr's one line before it on standard error
    (empty: none, a read-only shell)."""

    argv: list[str]
    env: dict[str, str] = field(repr=False)
    line: str


@dataclass(frozen=True)
class MysqlClient:
    """The MySQL-protocol client on this host: its command and whose it is (MariaDB or Oracle MySQL,
    whose TLS options differ)."""

    command: str = "mysql"
    flavour: MysqlFlavour = "mariadb"


def child_environment(environ: Mapping[str, str]) -> dict[str, str]:
    """The client's environment: PATH, HOME, the locale and the terminal and pager settings."""
    env = {name: value for name, value in environ.items() if name in KEPT or name.startswith("LC_")}
    env.setdefault("PATH", os.defpath)
    env.update(NO_HISTORY)
    return env


def _usage(what: str, why: str, action: str, command: str) -> ReplicatorError:
    """A usage mistake, before anything ran, exit 2: ``error: <what>``; ``next:`` gives
    ``command``, the why is the full rendering's."""
    return ReplicatorError(what, why=why, action=action, commands=(Command(command),),
                           exit_code=ExitCode.CONFIG_ERROR)


def _before_end(words: Sequence[str]) -> list[str]:
    """The words before a bare ``--``: after it, the client takes them as they are."""
    words = list(words)
    return words[:words.index("--")] if "--" in words else words


class ClientWords(NamedTuple):
    """The shell's own options given right after target or dsql, and the client's words."""

    write: bool
    yes: bool
    words: list[str]


TOOL_OPTIONS = ("--write", "--yes")


def client_arguments(rest: Sequence[str], which: str = "target") -> ClientWords:
    """``--write`` and ``--yes`` given right after target or dsql, in either order (argparse leaves
    them in the client's words; ``main`` lifts them too), and the client's own arguments, a leading
    ``--`` dropped. One of them later among the client's words (before a ``--``) is refused: psql or
    mysql would stop at an unknown option."""
    words, given = list(rest), set()
    while words[:1] and words[0] in TOOL_OPTIONS:
        given.add(words.pop(0))
    write, yes = "--write" in given, "--yes" in given
    if words[:1] == ["--"]:
        return ClientWords(write, yes, words[1:])
    later = [option for option in TOOL_OPTIONS if option in _before_end(words)]
    if later:
        # The fix with the placeholder, not the operator's SQL (YOUR_SQL); --yes after --write when
        # it was given, here or later.
        given_yes = " --yes" if "--yes" in given or "--yes" in later else ""
        raise _usage(f"{later[0]} goes right after {which}", why="psql or mysql would get it as an unknown option",
                     action=f"put {later[0]} right after {which}",
                     command=f"dfr shell {which} --write{given_yes} -c {YOUR_SQL}")
    return ClientWords(write, yes, words)


# --------------------------------------------------------------------------- psql's options

# psql's options as its getopt_long reads them: the short ones that take a value (the rest of the
# word, or the next word), and the long names (an unambiguous prefix is taken too).
PSQL_SHORT_VALUES = frozenset("cdfFhLopPRTUv")
PSQL_LONG_VALUES = ("command", "dbname", "file", "field-separator", "host", "log-file", "output", "port", "pset",
                    "record-separator", "table-attr", "username", "set", "variable")
PSQL_LONG_FLAGS = ("echo-all", "no-align", "echo-errors", "echo-queries", "echo-hidden", "html", "list",
                   "no-readline", "single-step", "single-line", "tuples-only", "version", "no-password", "password",
                   "expanded", "no-psqlrc", "help", "field-separator-zero", "record-separator-zero",
                   "single-transaction", "csv", "quiet")
_PSQL_SHORT_NAMES = {"c": "command", "f": "file", "1": "single-transaction"}


class PsqlOption(NamedTuple):
    """One option psql reads: ``words[start:end]`` holds it (and its value), ``name`` is its long
    name (``command``, ``file``, ``single-transaction``) or its letter, ``value`` its value."""

    start: int
    end: int
    name: str
    value: Optional[str]


def _long_name(given: str) -> Optional[str]:
    names = PSQL_LONG_VALUES + PSQL_LONG_FLAGS
    if given in names:
        return given
    found = [name for name in names if name.startswith(given)]
    return found[0] if len(found) == 1 else None          # ambiguous or unknown: psql refuses it


def psql_options(words: Sequence[str]) -> list[PsqlOption]:
    """The options psql reads from ``words``, in their order, up to a bare ``--``: a cluster such
    as ``-tAc SQL`` gives one entry for each letter, all over the same words."""
    words, found, i = list(words), [], 0
    while i < len(words):
        word = words[i]
        if word == "--":
            break
        if word.startswith("--"):
            given, eq, value = word[2:].partition("=")
            name = _long_name(given) or given
            if name in PSQL_LONG_VALUES and not eq and i + 1 < len(words):
                found.append(PsqlOption(i, i + 2, name, words[i + 1]))
                i += 2
                continue
            found.append(PsqlOption(i, i + 1, name, value if eq else None))
        elif word.startswith("-") and len(word) > 1:
            end = i + 1
            for at, letter in enumerate(word[1:], start=2):
                name = _PSQL_SHORT_NAMES.get(letter, letter)
                if letter in PSQL_SHORT_VALUES:
                    value = word[at:] or (words[i + 1] if i + 1 < len(words) else None)
                    end = i + 1 if word[at:] or i + 1 >= len(words) else i + 2
                    found.append(PsqlOption(i, end, name, value))
                    break
                found.append(PsqlOption(i, end, name, None))
            i = end
            continue
        i += 1
    return found


def psql_input(words: Sequence[str]) -> list[PsqlOption]:
    """The -c and -f options of ``words``: what psql runs instead of reading its standard input."""
    return [option for option in psql_options(words) if option.name in ("command", "file")]


def _refuse_single_transaction(words: Sequence[str]) -> None:
    if any(option.name == "single-transaction" for option in psql_options(words)):
        raise _usage("-1 does not go with the read-only dsql shell",
                     why="psql would open a read-write transaction of its own around the input, and BEGIN READ "
                         "ONLY would not take hold inside it; -c, -f and standard input run in one read-only "
                         "transaction already",
                     action="leave -1 out", command=f"dfr shell dsql -c {YOUR_SQL}")


def dsql_read_only(words: Sequence[str], *, terminal: bool) -> Optional[list[str]]:
    """psql's words for DSQL with its input inside one read-only transaction (S22): ``BEGIN READ
    ONLY`` before the first -c or -f and ``ROLLBACK`` after the last, both quiet (``DSQL_BEGIN``,
    ``DSQL_END``); with neither and standard input not a terminal, around ``-f -``. None: a
    terminal session, which nothing can put inside a transaction. -1 is refused."""
    _refuse_single_transaction(words)
    words = list(words)
    given = psql_input(words)
    bare = [option for option in given if option.value is None]
    if bare:
        # The last word: psql would take DSQL_END's -c for its value and ROLLBACK for a name. The
        # remedy names what goes there and shows the option it is about (the 2026-12-07 output
        # review, finding S22: "give it after it", and -c's example for -f).
        if bare[0].name == "command":
            raise _usage("-c needs the SQL to run", why="nothing follows it", action="put the SQL right after -c",
                         command=f"dfr shell dsql -c {YOUR_SQL}")
        raise _usage("-f needs a file to run", why="nothing follows it", action="put the file right after -f",
                     command="dfr shell dsql -f query.sql")
    if given:
        first, last = given[0].start, given[-1].end
        return [*words[:first], *DSQL_BEGIN, *words[first:last], *DSQL_END, *words[last:]]
    if terminal:
        return None
    end = words.index("--") if "--" in words else len(words)
    return [*words[:end], *DSQL_BEGIN, "-f", "-", *DSQL_END, *words[end:]]


def mysql_arguments(extra: Sequence[str]) -> list[str]:
    """psql's ``-c SQL`` (also ``--command SQL``, ``--command=SQL``, ``-cSQL``) for mysql, wherever
    it is before a ``--``: there -c is --comments and the SQL would be taken for a database name;
    -e runs it. More than one SQL text (-c or -e) is refused: MariaDB's mysql runs only the last -e,
    Oracle's joins them into one statement."""
    words, out, given = list(extra), [], 0
    i = 0
    while i < len(words):
        word = words[i]
        if word == "--":
            out.extend(words[i:])
            break
        if word in ("-c", "--command", "-e", "--execute"):
            if i + 1 >= len(words):
                raise _usage(f"{word} needs the SQL to run", why="nothing follows it",
                             action=f"put the SQL right after {word}", command=f"dfr shell target {word} {YOUR_SQL}")
            given += 1
            out += ["-e" if word in ("-c", "-e") else "--execute", words[i + 1]]
            i += 2
            continue
        if word.startswith(("--command=", "--execute=")):
            given += 1
            out.append("--execute=" + word.split("=", 1)[1])
        elif word.startswith(("-c", "-e")) and not word.startswith("--"):
            given += 1
            out += ["-e", word[2:]]
        else:
            out.append(word)
        i += 1
    if given > 1:
        raise _usage("mysql takes one -c", why=f"{given} SQL texts were given (-c or -e)",
                     action="put the statements in one -c", command="dfr shell target -c '<SQL 1>; <SQL 2>'")
    return out


# Prefixes mysql's option parser takes before a name: --maximum-init-command=X sets the init command
# too, and --skip- (or --disable-, --enable-) sets it to 0 or 1.
OPTION_PREFIXES = ("--loose-", "--skip-", "--disable-", "--enable-", "--maximum-")


def _is_init_command(word: str) -> bool:
    """mysql's --init-command: '-' and '_' are the same in its option names, the prefixes above may
    lead and MariaDB takes an unambiguous prefix. --init-command-add (it adds a statement) is not it."""
    name = word.split("=", 1)[0].replace("_", "-")
    while name.startswith(OPTION_PREFIXES):
        name = "--" + name.split("-", 3)[3]
    return len(name) >= len("--init-c") and "--init-command".startswith(name)


def _refuse_init_command(extra: Sequence[str]) -> None:
    """The read-only setting is the client's --init-command, and the client keeps only the last one."""
    if any(_is_init_command(word) for word in _before_end(extra)):
        raise _usage("--init-command would replace the shell's read-only setting",
                     why="the mysql client keeps one --init-command, the last one given",
                     action="give it to a read-write shell",
                     command="dfr shell target --write --init-command='SET NAMES utf8mb4'")


def find_mysql_client(path: Optional[str], *, run: Optional[Callable[..., Any]] = None) -> Optional[MysqlClient]:
    """The mariadb command first (MariaDB 11 deprecates the mysql name), else mysql, with its flavour
    from ``--version``. None when neither is installed."""
    import shutil
    import subprocess

    for command in ("mariadb", "mysql"):
        found = shutil.which(command, path=path)
        if found is None:
            continue
        try:
            done = (run or subprocess.run)([found, "--version"], capture_output=True, text=True, timeout=10,
                                           check=False)
            version = f"{done.stdout or ''}{done.stderr or ''}"
        except (OSError, subprocess.SubprocessError):
            version = ""
        return MysqlClient(command, "mariadb" if command == "mariadb" or "mariadb" in version.lower() else "mysql")
    return None


def _mysql_tls(tls: str, ca: str, flavour: MysqlFlavour) -> list[str]:
    if flavour == "mysql":              # Oracle MySQL 8.0 and later: --ssl-mode only
        return {"verify-full": ["--ssl-mode=VERIFY_IDENTITY", f"--ssl-ca={ca}"], "require": ["--ssl-mode=REQUIRED"],
                "disable": ["--ssl-mode=DISABLED"]}[tls]
    # MariaDB. With require, the certificate is not checked: MariaDB 11.4 checks it by default.
    return {"verify-full": [f"--ssl-ca={ca}", "--ssl-verify-server-cert"],
            "require": ["--ssl", "--disable-ssl-verify-server-cert"], "disable": ["--skip-ssl"]}[tls]


def target_write_line(freeze: Optional[Freeze]) -> str:
    """What a write on the target does, as the clause after ``read-write on <where>`` (H32, G12-12):
    replication writes there too until a rollback, after it the target is the application's
    database (its time is ``dfr status``'s); empty when the freeze is not known."""
    if freeze is None:
        return ""
    return ": the application's database" if freeze.frozen else ": replication writes here too"


def dsql_write_line(freeze: Optional[Freeze]) -> str:
    """What a write on DSQL does, as the clause after ``read-write on DSQL`` (H32, G12-02, G12-12):
    it is the application's database and a write replicates, or after a rollback it stays in
    DSQL; empty when the freeze is not known."""
    if freeze is None:
        return ""
    if freeze.frozen:
        return ": a write here stays in DSQL (replication is frozen)"
    return ", the application's database: writes replicate"


def read_freeze(cfg: ReplicatorConfig, *, opener: Optional[Callable[[ReplicatorConfig], Any]] = None,
                timeout: float = FREEZE_TIMEOUT_SECONDS) -> Optional[Freeze]:
    """The freeze, read over a connection of the replicator's account, within ``timeout``; None
    when it could not be read in time (the target out of reach, a refused login). A target
    without ``_dfr_meta`` is not frozen."""
    found: dict[str, Freeze] = {}

    def read() -> None:
        from ..meta import lease, schema

        try:
            db = (opener or _freeze_connection)(cfg)
        except Exception:  # noqa: BLE001 - unknown, and the shell opens anyway
            return
        try:
            if schema.schema_version(db) == 0:
                found["freeze"] = NOT_FROZEN
            else:
                state = lease.read_state(db)
                found["freeze"] = Freeze(state.frozen_at is not None, state.frozen_at)
            db.rollback()
        except Exception:  # noqa: BLE001 - as above
            pass
        finally:
            try:
                db.close()
            except Exception:  # noqa: BLE001 - a connection that is gone already
                pass

    # A thread, so that a connection slower than the timeout leaves the shell alone; the client
    # starts without waiting for it.
    worker = threading.Thread(target=read, name="dfr-shell-freeze", daemon=True)
    worker.start()
    worker.join(timeout)
    return found.get("freeze")


def _freeze_connection(cfg: ReplicatorConfig) -> Any:
    from ..target.connect import open_target
    from ..target.credentials import CredentialResolver

    return open_target(cfg.target, cfg.target.credentials, resolver=CredentialResolver(),
                       region=cfg.source.effective_region, application_name="dfr shell",
                       network_timeout=FREEZE_TIMEOUT_SECONDS)


def target_where(target: TargetConfig) -> str:
    """The target as the write line names it, the way start and status do: ``the clone <id>`` with
    clone_of and an RDS endpoint (``TargetConfig.place`` without ``of <original>``), ``the
    database <id>`` with existing, else ``TargetConfig.noun``. A rehearsal's clone reads apart from
    the real one by its id."""
    if target.clone_of is not None and rds_endpoint(target.host):
        return f"the clone {target.host_label}"
    if target.existing is not None:
        return f"the database {target.existing}"
    return target.noun()


def target_line(target: TargetConfig, freeze: Optional[Freeze]) -> str:
    """``read-write on <where><clause>``, one line within ``WIDTH`` cells: a name too long for it
    gives way to the shorter ones (``TargetConfig.noun``, then ``the target``), never the clause."""
    from .output import cells

    clause = target_write_line(freeze)
    forms = [f"{READ_WRITE} on {where}{clause}" for where in (target_where(target), target.noun(), "the target")]
    return next((form for form in forms if cells(form) <= WIDTH), forms[-1])


def target_shell(cfg: ReplicatorConfig, extra: Sequence[str], *, resolver: Any = None,
                 environ: Optional[Mapping[str, str]] = None, write: bool = False,
                 mysql: Optional[MysqlClient] = None, freeze: Optional[Freeze] = NOT_FROZEN) -> Shell:
    """psql (``-X``) or mysql on the target, as the replicator's admin account connects. Without
    ``write`` the session is read-only (PGOPTIONS, or mysql's one --init-command, S22), and dfr
    says nothing before the client; with it, the one line says where a write goes and what it does
    there (H32)."""
    from ..target.credentials import CredentialResolver

    target = cfg.target
    port = target.effective_port
    creds_config = target.admin_credentials or target.credentials
    creds = (resolver or CredentialResolver()).resolve(creds_config, host=target.host, port=port,
                                                       region=cfg.source.effective_region)
    env = child_environment(os.environ if environ is None else environ)
    ca = target.tls_ca_file or certs.path(certs.RDS_BUNDLE)
    if target.engine == "aurora-postgresql":
        sslmode = {"verify-full": "verify-full", "require": "require", "disable": "disable"}[target.tls]
        dsn = _conninfo(host=target.host, port=port, dbname=target.database, user=creds.username,
                        sslmode=sslmode, **({"sslrootcert": ca} if target.tls == "verify-full" else {}))
        options = "-c TimeZone=UTC" + ("" if write else f" {READ_ONLY_PG}")
        env.update(PGPASSWORD=creds.password, PGAPPNAME="dfr shell", PGOPTIONS=options)
        argv = ["psql", "-X", dsn, *extra]
    else:
        client = mysql or MysqlClient()
        if not write:
            _refuse_init_command(extra)
        env.update(MYSQL_PWD=creds.password)
        argv = [client.command, f"--host={target.host}", f"--port={port}", f"--user={creds.username}",
                *_mysql_tls(target.tls, ca, client.flavour), *([] if write else [READ_ONLY_MYSQL]),
                *mysql_arguments(extra)]
    # An IAM token's 15 minutes are the runbook's (SQL shells): the client's own error says when a
    # reconnect fails.
    return Shell(argv, env, target_line(target, freeze) if write else "")


def _conninfo(**params: Any) -> str:
    """A libpq connection string, each value quoted where it needs it (a space, a quote, a backslash)."""
    from psycopg.conninfo import make_conninfo

    return make_conninfo("", **params)


def dsql_shell(cfg: ReplicatorConfig, extra: Sequence[str], *,
               session_factory: Optional[Callable[..., Any]] = None,
               environ: Optional[Mapping[str, str]] = None, freeze: Optional[Freeze] = NOT_FROZEN,
               write: bool = False, terminal: bool = False) -> Shell:
    """psql (``-X``) on DSQL as ``source.database_role``, with an IAM token. Without ``write``,
    -c, -f and standard input (``terminal`` False) run inside BEGIN READ ONLY … ROLLBACK, and dfr
    says nothing before the client; a terminal session is not guarded, and its line says so first.
    With ``write`` the line says what a write does (H32)."""
    words = list(extra) if write else dsql_read_only(extra, terminal=terminal)
    import boto3

    src = cfg.source
    host, region, role = src.effective_endpoint, src.effective_region, src.database_role
    try:
        client = calltrace.attach((session_factory or boto3.session.Session)(region_name=region).client("dsql"))
        generate = (client.generate_db_connect_admin_auth_token if role == "admin"
                    else client.generate_db_connect_auth_token)
        token = generate(Hostname=host, Region=region, ExpiresIn=DSQL_TOKEN_SECONDS)
    except Exception as exc:  # noqa: BLE001 - botocore raises many types; nothing secret is in its message
        # Line 1 short and without the endpoint (it wrapped); the cause as a ✗ row, which the
        # screen keeps: a shell is a view, with no --verbose and no full rendering to hold it.
        said = next(iter(str(exc).strip().splitlines()), "").strip() or type(exc).__name__
        raise ReplicatorError("cannot create an IAM token for DSQL", why=f"✗ {said}",
                              action="check this host's instance role and source.region",
                              commands=(config_show("source.region"),)) from None
    env = child_environment(os.environ if environ is None else environ)
    env.update(PGPASSWORD=token, PGAPPNAME="dfr shell")
    ca = src.tls_ca_file or certs.path(certs.AMAZON_TRUST_ROOTS)
    dsn = _conninfo(host=host, port=5432, dbname="postgres", user=role, sslmode="verify-full", sslrootcert=ca)
    if write:
        line = f"{READ_WRITE} on DSQL{dsql_write_line(freeze)}"
    elif words is None:
        # Not guarded: said first, with the inputs that are (S5); no freeze read, and no claim one
        # would have to back. Aurora DSQL's one-hour connection is the runbook's (SQL shells).
        line = DSQL_TERMINAL
    else:
        line = ""
    return Shell(["psql", "-X", dsn, *(extra if words is None else words)], env, line)


def install_command(client: str) -> Command:
    """One line that tries install.sh's packages in turn (an older release has no postgresql17)."""
    return Command(" || ".join(f"sudo dnf install -y {package}" for package in PACKAGES[client]))


def _not_installed(client: str) -> ReplicatorError:
    """``refused: <client> is not installed on this host`` (G12-17): nothing ran, exit 1. A missing
    optional client is said by the command that needs it, not by install (conventions §7)."""
    return ReplicatorError(f"{client} is not installed on this host", why=WHY_MISSING[client], action="install it",
                           commands=(install_command(client),), kind="refused")


def _isatty(stream: object) -> bool:
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty and isatty())
    except ValueError:                  # a closed stream
        return False


def say_line(line: str, stream: Any = None, *, color: bool = False) -> None:
    """dfr's one line before the client, on ``stream`` (standard error): ``read-write`` bold, the
    rest plain; nothing for an empty line (a read-only shell)."""
    from .output import paint

    if not line:
        return
    stream = sys.stderr if stream is None else stream
    if line.startswith(READ_WRITE):
        line = paint(READ_WRITE, "bold", enabled=color) + line[len(READ_WRITE):]
    stream.write(line + "\n")
    stream.flush()


def run_shell(cfg: ReplicatorConfig, which: Literal["target", "dsql"], rest: Sequence[str], *,
              write: bool = False, gate: Gate = GO, terminal: Optional[bool] = None,
              config_path: Optional[str] = None) -> int:
    """The client on the target or DSQL (S22); with ``write`` (or ``--write`` right after target or
    dsql), read-write (S23). Nothing asks (G12), in a terminal or without one: the client starts
    after its one line; ``--yes`` changes nothing. ``terminal`` None: whether standard input is a
    terminal (DSQL's read-only input is wrapped otherwise).

    Before the clone (S15, ``host_state.no_clone``): the target's shell is refused before a
    credential is read or a client looked for; DSQL's opens, without the freeze read, which could
    only wait for a target that is not there (its line then says nothing about writes, H32)."""
    import shutil

    from .. import host_state
    from .output import color_enabled

    given = client_arguments(rest, which)
    write, extra = write or given.write, given.words
    terminal = _isatty(sys.stdin) if terminal is None else terminal
    if which == "dsql" and not write:
        _refuse_single_transaction(extra)                   # before the token
    missing = host_state.no_clone(cfg, config_path)
    if which == "target" and missing is not None:
        from .. import services

        # Before the AWS preparation dfr alone, not the clone's script (R5-C); DSQL's shell reads nothing.
        raise host_state.refusal(cfg, config_path, aws=services.default_services(cfg).aws) or missing
    path = child_environment(os.environ).get("PATH")
    mysql: Optional[MysqlClient] = None
    if which == "dsql" or cfg.target.engine == "aurora-postgresql":
        if shutil.which("psql", path=path) is None:         # before the freeze is read: it can take 5 s
            raise _not_installed("psql")
    else:
        mysql = find_mysql_client(path)
        if mysql is None:
            raise _not_installed("mysql")
    # The freeze only for the line that says what a write does: --write on either side (H32).
    freeze = read_freeze(cfg) if write and missing is None else None
    if which == "dsql":
        shell = dsql_shell(cfg, extra, freeze=freeze, write=write, terminal=terminal)
    elif mysql is None:
        shell = target_shell(cfg, extra, write=write, freeze=freeze)
    else:
        shell = target_shell(cfg, extra, write=write, mysql=mysql, freeze=freeze)
    if shutil.which(shell.argv[0], path=shell.env.get("PATH")) is None:
        raise _not_installed("psql" if shell.argv[0] == "psql" else "mysql")
    # The CLI's color decision (--no-color, NO_COLOR) for a line on standard error.
    say_line(shell.line, sys.stderr, color=gate.color and color_enabled(sys.stderr))
    return run_client(shell)


def _let_the_client_have_it(signum: int, frame: Any) -> None:
    """Ctrl-C or Ctrl-\\ while the client runs: the client got it too, and acts on it."""


def run_client(shell: Shell) -> int:
    """The client shares the terminal's foreground group with us, so Ctrl-C reaches both. psql and
    mysql cancel the query or clear the line on it; we let it pass (and Ctrl-\\) while the client
    runs, or subprocess would kill the client. A handler that does nothing, not SIG_IGN: exec gives
    the client the default handling back, where an ignored signal would stay ignored; and it is set
    before the client starts, so a Ctrl-C at that moment cannot leave the client running without us.
    A client ended by a signal exits 128 + its number, as a shell reports it."""
    import signal
    import subprocess

    kept = {sig: signal.signal(sig, _let_the_client_have_it) for sig in (signal.SIGINT, signal.SIGQUIT)}
    try:
        # An argv list, no shell: psql or the mysql client, the configured connection and the
        # operator's own words for their own SQL client (no trust boundary crossed).
        code = subprocess.Popen(shell.argv, env=shell.env).wait()  # nosec B603  # nosemgrep: python.lang.security.audit.dangerous-subprocess-use-audit
    finally:
        for sig, handler in kept.items():
            signal.signal(sig, handler)
    return 128 - code if code < 0 else code
