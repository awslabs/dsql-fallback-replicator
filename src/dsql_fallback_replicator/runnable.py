# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The commands an operator is told to run, written one way everywhere (D108).

Actions, ``next:`` lines and hints are copied into a shell on the replicator host, so each
names a command that works there as printed: the ``dfr`` wrapper (deploy/dfr), which runs the
replicator's commands as the service user with the configuration and the env file (D104), and
the service's own as root: ``dfr start`` (prepares when needed, checks, then systemctl enable
--now, or a restart of a running replicator), ``dfr stop`` (``--disable``) and ``dfr logs``
(journalctl). The replicator's commands are written out (``dfr verify --tables …``); these are
built here, in the new names (S7) and without their confirmation (S4): a command printed for a
person asks in a terminal; only a script's line carries ``--yes`` (``Command.confirmed``).

A remedy is a note in prose plus ``Command`` values (``ReplicatorError.commands``,
``Check.commands``): the renderer prints each command on a line of its own at indent 4, wrapped
with `` \\`` past 76 columns (``wrap_command``), with a ``[host]`` or ``[admin shell]`` tag after the
label of the line above when it runs on the other machine. This module stays free of heavy
imports, so that ``errors.py`` can import it.
"""

from __future__ import annotations

import os
import re
import shlex
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Literal, Optional

SERVICE = "dsql-fallback-replicator"

Where = Literal["host", "admin shell"]
Phase = Literal["active", "stopped", "never"]


@dataclass(frozen=True)
class Command:
    """One command an operator runs as printed (D108): one shell command line, every value the
    tool knows filled in, no backtick, no newline. The renderer wraps it (D1, R5).

    ``confirmed``: the command carries its confirmation (``--yes``, ``state unfreeze --yes
    --reason``; ``rollback --apply`` asks in a terminal since rank 9 of the 2026-12-09 CLI
    benchmark, so only with ``--yes``) on purpose: the non-terminal preview's ``next:``, an error shown to
    someone already using the flag, a line a script runs (S4). A command printed for a person is
    never confirmed. It takes part in equality and stays out of ``text``."""

    text: str
    where: Where = "host"
    confirmed: bool = False

    def __post_init__(self) -> None:
        if not self.text or "\n" in self.text or "`" in self.text:
            raise ValueError(f"a command is one line without backticks: {self.text!r}")
        if self.where not in ("host", "admin shell"):
            raise ValueError(f"a command runs on the host or in the admin shell, not {self.where!r}")
        if not isinstance(self.confirmed, bool):
            raise ValueError(f"confirmed is True or False, not {self.confirmed!r}")


# What shlex.quote leaves alone; anything else is quoted.
_SAFE_WORD = re.compile(r"[\w@%+=:,./-]+", re.ASCII)
# Inside double quotes these still mean something to the shell (and ! to an interactive one).
_NOT_IN_DOUBLE_QUOTES = re.compile(r'["$`\\!]')


def quote(word: str) -> str:
    """A word as the shell reads it back: as it is when it needs nothing, in double quotes when
    they are enough (``"<why you roll back>"``, a reason with an apostrophe), else shlex.quote."""
    if _SAFE_WORD.fullmatch(word):
        return word
    if word and not _NOT_IN_DOUBLE_QUOTES.search(word):
        return f'"{word}"'
    return shlex.quote(word)


def dfr(*words: str) -> Command:
    """``dfr`` and its words, each quoted when it has spaces or characters the shell reads."""
    if not words:
        raise ValueError("dfr needs a command")
    return Command(" ".join(["dfr", *(quote(word) for word in words)]))


def aws(service: str, operation: str, *options: str, region: str) -> Command:
    """An AWS CLI command for the admin shell, always with ``--region`` (one line: the renderer
    wraps it). Each option is one word, quoted when it needs it."""
    if not region:
        raise ValueError("an aws command needs its region")
    words = [service, operation, *options, "--region", region]
    return Command(" ".join(["aws", *(quote(word) for word in words)]), where="admin shell")


# The first keywords of a statement that only reads (S39): a read-only ``dfr shell … -c`` the tool
# prints runs in a read-only session (DSQL: BEGIN READ ONLY), which refuses anything else. A check
# of the tool's own printed lines, not of what an operator types.
READ_STARTS = frozenset(["SELECT", "WITH", "SHOW", "EXPLAIN", "TABLE", "VALUES"])
# Words that make an EXPLAIN run its statement.
_ANALYZE = frozenset(["ANALYZE", "ANALYSE"])
# The keywords an EXPLAIN's statement starts with: its options are the words before one of them.
_EXPLAINED = frozenset(["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "TABLE", "VALUES",
                        "CREATE", "EXECUTE", "DECLARE", "FOR"])
# Words that change data or take row locks wherever they stand in a statement (a data-changing WITH,
# SELECT … INTO a new table, SELECT … FOR UPDATE or FOR SHARE, LOCK IN SHARE MODE), and the functions
# a SELECT calls that change state (sequences, replication slots, other sessions). Not every such
# function: the ones a printed line of the tool's could name.
_CHANGES = frozenset(["INSERT", "UPDATE", "DELETE", "MERGE", "INTO", "SHARE",
                      "NEXTVAL", "SETVAL", "PG_DROP_REPLICATION_SLOT", "PG_CREATE_LOGICAL_REPLICATION_SLOT",
                      "PG_CREATE_PHYSICAL_REPLICATION_SLOT", "PG_REPLICATION_SLOT_ADVANCE",
                      "PG_TERMINATE_BACKEND", "PG_CANCEL_BACKEND"])
# A piece PostgreSQL, MySQL, psql and mysql all read the same way: a string literal, a quoted
# identifier, a "-- " comment (MySQL needs the space), a /* */ comment; or one other character.
_SQL_PIECE = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*"|`(?:[^`]|``)*`|--(?=\s|$)[^\n]*"""
                        r"""|/\*(?P<block>.*?)\*/|(?P<char>.)""", re.DOTALL)
_SQL_TOKEN = re.compile(r"[A-Za-z_][A-Za-z_0-9]*|[();]")


def _sql_tokens(sql: str) -> Optional[list[str]]:
    """The keywords and names (upper case), parentheses and semicolons of ``sql``, its literals,
    quoted identifiers and comments left out. None when the dialects or the clients could read it
    differently, so that its statements cannot be told: a backslash (a string escape in MySQL and
    ``E''``, a psql or mysql command such as ``\\gexec``), ``$`` (PostgreSQL's dollar quotes), ``#``
    (a MySQL comment), ``--`` without a space after it (a comment in PostgreSQL only), a nested
    ``/*`` (PostgreSQL nests them), ``/*!`` (MySQL runs it); and a quote or a comment that does not
    end."""
    if "\\" in sql:
        return None
    code: list[str] = []
    for match in _SQL_PIECE.finditer(sql):
        char, block = match.group("char"), match.group("block")
        if block is not None:
            if "/*" in block or block.startswith(("!", "M!")):
                return None
            code.append(" ")
        elif char is None:
            code.append(" ")
        elif char in "'\"`$#" or sql.startswith(("/*", "--"), match.start()):
            return None
        else:
            code.append(char)
    return [token.upper() for token in _SQL_TOKEN.findall("".join(code))]


def reads_only(sql: str) -> bool:
    """Every statement of ``sql`` only reads: its first keyword is one of ``READ_STARTS``, an
    EXPLAIN is not followed by ANALYZE (``EXPLAIN (ANALYZE) …`` included), and any other statement
    holds no word that changes data (``WITH … DELETE``, ``SELECT … INTO``, ``… FOR UPDATE``,
    ``SELECT nextval(…)``). Case, leading spaces, literals and comments are ignored; an empty text
    is no read, and so is a text the dialects could read differently (``_sql_tokens``): when in
    doubt, False (the printed line then needs ``--write``)."""
    tokens = _sql_tokens(sql)
    if tokens is None:
        return False
    statements: list[list[str]] = [[]]
    for part in tokens:
        if part == ";":
            statements.append([])
        else:
            statements[-1].append(part)
    found = False
    for statement in statements:
        words = [token for token in statement if token not in ("(", ")")]
        if not words:
            continue
        found = True
        if words[0] not in READ_STARTS:
            return False
        if words[0] == "EXPLAIN":
            options = []
            for word in words[1:]:
                if word in _EXPLAINED:
                    break
                options.append(word)
            if _ANALYZE & set(options):
                return False
        elif _CHANGES & set(words):
            return False
    return found


def shell_sql(statement: str, *, on: Literal["target", "dsql"] = "target", write: bool = False) -> Command:
    """``dfr shell target|dsql [--write] -c "<statement>"``: SQL the operator runs through the
    replicator's own connection. The statement goes in double quotes, so it may not hold ``"``,
    ``$``, a backtick or a newline. Without ``write`` the shell is read-only (S22: the target's
    session setting, DSQL's ``BEGIN READ ONLY``), so the statement must only read
    (``reads_only``, S39); a write is printed with ``--write`` (DSQL's too, S23), which runs at
    once in a terminal (without one it needs ``--yes``)."""
    if re.search(r'["$`\n]', statement):
        raise ValueError(f"the statement cannot go in double quotes as it is: {statement!r}")
    if on not in ("target", "dsql"):
        raise ValueError(f"dfr shell opens target or dsql, not {on!r}")
    if not write and not reads_only(statement):
        raise ValueError(f"the read-only shell refuses it: {statement!r} needs write=True (--write)")
    return Command(f'dfr shell {on}{" --write" if write else ""} -c "{statement}"')


def start_commands() -> tuple[Command, ...]:
    """Every ``next:`` that starts replication, or applies a change to a running replicator:
    ``dfr start`` (S8: it restarts a running replicator after checking; S30: it clears the
    crash-loop sentinel itself, after showing why)."""
    return (dfr("start"),)


def logs_command(*, since: Optional[str] = None, errors: bool = False) -> Command:
    """``dfr logs [--errors] [--since '<time>']``: the service's journal, from ``since`` (a time
    journalctl takes) on when given; ``--errors``: the errors only."""
    words = ["dfr logs", *(["--errors"] if errors else [])]
    if since:
        words += ["--since", f"'{since}'" if "'" not in since else shlex.quote(since)]
    return Command(" ".join(words))


def init_command() -> Command:
    """``dfr init``, before and after the first start (S28): in a terminal init asks whether the
    migration finished; scripts give ``--confirm-migration-complete --yes``."""
    return dfr("init")


def check_command() -> Command:
    """``dfr check``: would run start now, and init's checks (S15, S40)."""
    return dfr("check")


def after_config_change(*, init_section: bool, phase: Phase, started: bool,
                        existing: Optional[str] = None) -> tuple[str, tuple[Command, ...]]:
    """The note and the one command after a change of the configuration or the env file (S29).

    Once replication has started: ``dfr start``, which restarts an active run and starts a
    stopped one, after its checks; it joins init when the change is in a section init checks
    (``init_section``, INIT_KEY's digest: S8), which the note no longer tells apart. Before the
    first start (``started`` False): ``dfr check``, since nothing printed on a preparation day
    starts replication (dfr start uses it on the cut over day). ``phase``, the unit's state, picks
    the note: ``restart replication to apply it`` while it is active, ``start replication to apply
    it`` once stopped (the 2026-12-18 redesign, G02-running-config-changed and
    G03-configure-edit-change-written: what dfr start does is its own screen's to say).
    ``existing`` (target.existing): no cut over day is named (NC-33)."""
    if not started:
        if existing:
            return "replication uses it when it starts; to see what the checks say now", (check_command(),)
        return ("replication uses it when it starts, on the cut over day; to see what the checks say now",
                (check_command(),))
    note = "restart replication to apply it" if phase == "active" else "start replication to apply it"
    return note, (dfr("start"),)


def return_to_dsql_steps(*, unfrozen_at: Optional[str]) -> tuple[Command, ...]:
    """The one recipe for returning to DSQL after a rollback (F80, OP16), or after a drop of the
    replication state (S12: the drop's time). While the target is still frozen (``unfrozen_at``
    None): forget the old replication state, then unfreeze (it asks for the reason). Once unfrozen
    (the marker's time, ``2026-12-05T10:00:00Z``): read DSQL from that moment, prepare and start,
    load every table again and verify them. Each asks in a terminal (S4)."""
    if unfrozen_at is None:
        return dfr("admin", "state", "reset"), dfr("admin", "state", "unfreeze")
    return (config_set("baseline.mode=snapshot", "baseline.start=at-timestamp", f"baseline.cutover_at={unfrozen_at}"),
            init_command(), dfr("start"), dfr("admin", "resync", "--all"), dfr("verify"))


def rebuild_after_stream_replaced_commands() -> tuple[Command, ...]:
    """``rebuild_after_stream_replaced()`` as commands, one per line, each asking in a terminal."""
    return (dfr("admin", "checkpoint", "reset", "--all", "--to", "oldest", "--accept-stream-replaced"),
            dfr("start"), dfr("admin", "resync", "--all"))


def tables_command(tables: Optional[Sequence[str]] = None, every: bool = False) -> Command:
    """``dfr status --tables [T1,T2] [--verbose]`` (S19): the mapping's tables, those named, or
    every one with ``every``."""
    words = ["status", "--tables"]
    if tables:
        words.append(",".join(tables))
    return dfr(*words, *(["--verbose"] if every else []))


def config_show(*keys: str) -> Command:
    """``dfr config [KEY …]`` (S18): the configuration as run reads it, checked."""
    return dfr("config", *keys)


def config_set(*assignments: str) -> Command:
    """``dfr config set KEY=VALUE …`` (S17): each assignment one word (``KEY=V``, ``KEY+=ITEM``,
    ``KEY-=ITEM``, ``KEY=``), quoted when it needs it. It shows the change, then asks."""
    if not assignments or not all("=" in assignment for assignment in assignments):
        raise ValueError(f"dfr config set takes KEY=VALUE assignments: {assignments!r}")
    return dfr("config", "set", *assignments)


def config_add(key: str, item: str) -> Command:
    """``dfr config set KEY+=ITEM``: one item added to a list (the old ``dfr config add``)."""
    return config_set(f"{key}+={item}")


def config_unset(key: str) -> Command:
    """``dfr config set KEY=``: the key taken out of ``90-local.yaml`` (the old ``dfr config unset``)."""
    return config_set(f"{key}=")


def set_password_command(name: str) -> Command:
    """``dfr config set-password NAME``: a password into the env file, typed twice."""
    return dfr("config", "set-password", name)


def stop_command(disable: bool = False) -> Command:
    """``dfr stop [--disable]``: stop run; ``--disable``: keep it off at boot too (S9)."""
    return dfr("stop", *(["--disable"] if disable else []))


def activity_command() -> Command:
    """``dfr logs --activity``: who ran what on this host (S20)."""
    return dfr("logs", "--activity")


def dlq_list_command(*, status: Optional[str] = None, table: Optional[str] = None, limit: Optional[int] = None,
                     verbose: bool = False) -> Command:
    """``dfr admin dlq [--status S] [--table T] [--limit N] [--verbose]``: the dead letters (S21)."""
    words = ["admin", "dlq"]
    if status:
        words += ["--status", status]
    if table:
        words += ["--table", table]
    if limit is not None:
        words += ["--limit", str(limit)]
    return dfr(*words, *(["--verbose"] if verbose else []))


def checkpoint_show_command() -> Command:
    """``dfr admin checkpoint``: the shards' checkpoints (S21)."""
    return dfr("admin", "checkpoint")


def transactions_show_command(*statuses: str) -> Command:
    """``dfr admin transactions [--status S …]``: the incomplete transactions (S21)."""
    return dfr("admin", "transactions", *[word for status in statuses for word in ("--status", status)])


# The service's configuration file (the dfr wrapper passes it), and the replicator itself, for a
# configuration of another name (a rehearsal's): the wrapper cannot take a second file.
HOST_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
BINARY = "/opt/dsql-fallback-replicator/bin/dsql-fallback-replicator"
# What the wrapper gives the program besides the file: the service's state directory and env file.
STATE_DIR = "/var/lib/dsql-fallback-replicator"
ENV_FILE = "/etc/dsql-fallback-replicator/env"
# The last line of every script the admin shell gets from the host: the script is one function,
# called by that line, so a script cut short or an empty one (setup failed on the host) runs
# nothing, and the run line refuses it. The admin shell checks it on the script it unpacked
# (``PACKED``): a cut or damaged transfer does not even unpack.
SCRIPT_END = 'main "$@"  # dfr-end'


def install_config_command(source: str, dest: str = HOST_CONFIG) -> Command:
    """Install a configuration the operator wrote, keeping the old one as ``<dest>~`` (OP11)."""
    return Command(" ".join(["sudo install -b -m 0640 -o root -g dfr", quote(source), quote(dest)]))


# The forms dfr-fetch gets from the host (D48: four). The preparation is "prepare" since the
# 2026-12-07 hands-on test: "setup" read as if the whole setup were done, and the script only
# prepares the AWS side (the clone and the start come later). One name everywhere: the script
# dfr-prepare.sh, its log prepare.log, ./dfr-run prepare and dfr setup's form. The tools of
# version 5 also take a form not here, as a later host adds one (setup_cmd._NOT_A_FORM, less
# setup_cmd.NOT_FETCHED); this host prints only these. ``access`` (batch F): the access script of a
# database that exists now (target.existing), where it runs: after the preparation, before the
# stream and the teardown (``setup_cmd._LISTED`` reads it in this order).
FETCH_FORMS = ("prepare", "clone", "access", "stream", "teardown")
# The preparation's name before that test (S7): dfr-fetch and dfr-run still take it, with its
# own files (dfr-setup.sh, setup.log), so that an earlier bootstrap block's last line, which saved
# dfr-setup.sh and runs ./dfr-run setup --local, finds its copy. Never printed by the tool.
FETCH_ALIASES = {"setup": "prepare"}
# The admin shell's directory, where the preparation script writes dfr-fetch and dfr-run (D25).
ADMIN_SHELL_DIR = "~/dfr-setup"


def _form(form: str) -> str:
    if form not in FETCH_FORMS:
        raise ValueError(f"dfr-fetch gets {', '.join(FETCH_FORMS)}, not {form!r}")
    return form


def _stem(config: Optional[str]) -> str:
    """``-<stem>`` of a configuration other than the service's, or "". A stem with a character a
    shell reads is refused (``plain_path``, finding F1): it would go into a command pasted in the
    admin shell as it is (``./dfr-run clone-<stem>``; the review of 2026-12-08, SAFE-1)."""
    if not config or config == HOST_CONFIG:
        return ""
    stem = PurePosixPath(config).stem
    if not PLAIN_WORD.fullmatch(stem):
        plain_path(config)              # refused, by the whole path (it holds the stem)
    return "-" + stem


def run_commands(form: str, config: Optional[str] = None, **options: Any) -> tuple[Command, ...]:
    """``(run_command(...),)``, or () when the configuration's name cannot go into the admin shell's
    commands (F1): for a line built after a write or inside another error, whose own outcome or
    diagnosis stands without the command (SAFE-1)."""
    if config and config != HOST_CONFIG and not PLAIN_WORD.fullmatch(PurePosixPath(config).stem):
        return ()
    return (run_command(form, config, **options),)


def fetch_command(form: str, config: Optional[str] = None) -> Command:
    """``cd ~/dfr-setup && ./dfr-fetch <form>``: gets a form's script from the host and shows its
    values; ``./dfr-fetch-<stem>`` for a configuration other than the service's (a rehearsal's)."""
    return Command(f"cd {ADMIN_SHELL_DIR} && ./dfr-fetch{_stem(config)} {_form(form)}", where="admin shell")


def run_command(form: str, config: Optional[str] = None, *, env: Sequence[str] = (), yes: bool = False,
                local: bool = False) -> Command:
    """``cd ~/dfr-setup && [VAR=value ...] ./dfr-run <name> [--yes] [--local]`` (S24): gets the
    script from the host, shows it with the values it will use, asks, then runs it and keeps its
    log; the name is the one ``script_names`` gives (the form, ``-<stem>`` after it for a
    rehearsal's). ``env``: ``VAR=value`` assignments for the script only, each value quoted when it
    needs it. ``yes``: no question, for a line a script runs (the command is ``confirmed``, S4).
    ``local``: the copy already fetched."""
    _form(form)
    name = script_names(form, config)[1].removesuffix(".log")
    assignments = []
    for item in env:
        variable, equals, value = item.partition("=")
        if not equals or not re.fullmatch(r"[A-Z_][A-Z0-9_]*", variable):
            raise ValueError(f"an assignment is VAR=value: {item!r}")
        assignments.append(f"{variable}={quote(value) if value else ''}")
    options = [*(["--yes"] if yes else []), *(["--local"] if local else [])]
    return Command(" ".join([f"cd {ADMIN_SHELL_DIR} &&", *assignments, f"./dfr-run {name}", *options]),
                   where="admin shell", confirmed=yes)


def program_command(config: str, *words: str) -> Command:
    """The program itself for a configuration other than the service's (a rehearsal's, S31, which
    batch D reopened: STYLE rule 39):
    ``sudo -u dfr DFR_STATE_DIR=… DFR_ENV_FILE=… <the program> <FILE> <words>``, as the wrapper runs
    it. The renderer wraps it (R5); under the file's own context (``dfr --config NAME``, batch D)
    a screen prints it as ``dfr --config NAME <words>`` (``shown``)."""
    if not words:
        raise ValueError("the program needs a command")
    return Command(" ".join(["sudo -u dfr", f"DFR_STATE_DIR={STATE_DIR}", f"DFR_ENV_FILE={ENV_FILE}", BINARY,
                             quote(config), *(quote(word) for word in words)]))


# The rehearsal context (the benchmark review of 2026-12-09, other1 and other3; batch D, D10-D12).
# ``dfr --config NAME …`` is the wrapper's (deploy/dfr): it runs the command with
# /etc/dsql-fallback-replicator/NAME.yaml in place of the service's file and gives the program
# ``DFR_CONTEXT=NAME``. The context changes how commands are printed, and nothing else: no check,
# no file, no route. Under it, ``shown`` prints a ``dfr …`` command as ``dfr --config NAME …``, and
# the program's own form for that file (``program_command``, ``host_state.alone``,
# ``layers.write_commands``: what was printed for a rehearsal before) as the same short form, so
# that a rehearsal's screens name its own file wherever they are built. ``start``, ``stop`` and
# the other words that drive the service get it too: with ``--config`` the wrapper runs them as
# dfr, and the program refuses them with the rehearsal's own way (its foreground run), never
# ``dfr start``, which would drive the service from a rehearsal's screen. The words that read the
# host's and never a configuration's (``SERVICE_ONLY``) stay as they are; so does the teardown's
# root form (``teardown_cmd.own_command``: ``sudo … <the program> NAME.yaml teardown``). No
# context is kept between commands (other3): each one names it.
CONTEXT_ENV = "DFR_CONTEXT"
CONTEXT_DIR = str(PurePosixPath(HOST_CONFIG).parent)
# The wrapper's rule for NAME: a letter or a digit, then letters, digits, _ and -, 64 at most, and
# not config (the service's own file).
CONTEXT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", re.ASCII)
SERVICE_ONLY = frozenset({"logs", "--version", "help"})
# What a rehearsal does where the service's screens name a command that drives its unit or reads
# its journal (the review of batch D, D-UX-1): start is its foreground run (``shown``); stop and
# disable, and the journal, have no command (``in_rehearsal``).
SERVICE_START = frozenset({"start", "restart"})
SERVICE_STOP = frozenset({"stop", "disable"})
FOREGROUND_STOP = "Ctrl-C in its terminal stops a rehearsal's replicator, which runs in the foreground"
FOREGROUND_LOG = "a rehearsal's replicator logs to its own terminal, not the service's journal"
# And the commands of the service's file whatever the context: configure --rehearsal writes a
# rehearsal's file from config.yaml (refused with another one).
_SERVICE_FORMS = ("configure --rehearsal ",)
# The context of this command: set by cli.main from DFR_CONTEXT (``set_context``), None otherwise.
CONTEXT: Optional[str] = None


def context_name(name: Optional[str]) -> bool:
    """``name`` is one ``dfr --config`` takes (the wrapper's rule)."""
    return bool(name) and name != "config" and CONTEXT_NAME.fullmatch(name or "") is not None


def context_file(name: str) -> str:
    """The file ``dfr --config NAME`` runs with: ``/etc/dsql-fallback-replicator/NAME.yaml``."""
    return f"{CONTEXT_DIR}/{name}.yaml"


def file_context(config_path: Optional[str]) -> Optional[str]:
    """The name ``dfr --config NAME`` takes for ``config_path`` (``/etc/dsql-fallback-replicator/
    NAME.yaml``), or None: the service's file, another directory's, a name the wrapper refuses."""
    if config_path is None:
        return None
    path = PurePosixPath(os.path.abspath(config_path))
    name = path.stem if path.suffix == ".yaml" else ""
    return name if str(path.parent) == CONTEXT_DIR and context_name(name) else None


def file_command(config_path: Optional[str], *words: str) -> Command:
    """``dfr <words>`` for ``config_path`` whatever this command's context, for a text printed
    where no context is (the admin shell's scripts, D-SAFE-4 of batch D's review): the service's
    file ``dfr …``, a rehearsal's next to it ``dfr --config NAME …``, another file the program's
    own form (``program_command``; with no words, its file alone)."""
    if config_path is None or os.path.abspath(config_path) == HOST_CONFIG:
        return dfr(*words)
    name = file_context(config_path)
    if name is not None:
        return Command(" ".join([f"dfr --config {name}", *(quote(word) for word in words)]))
    if not words:
        return Command(" ".join(["sudo -u dfr", f"DFR_STATE_DIR={STATE_DIR}", f"DFR_ENV_FILE={ENV_FILE}", BINARY,
                                 quote(config_path)]))
    return program_command(config_path, *words)


def set_context(name: Optional[str], config_path: Optional[str]) -> Optional[str]:
    """The context for this command, from the wrapper's ``DFR_CONTEXT``: taken only when the
    configuration the command runs with is that name's file, so that a stray variable never makes
    a screen name a file it does not read; None otherwise (and with no name)."""
    global CONTEXT
    taken = context_name(name) and config_path is not None and os.path.abspath(config_path) == context_file(str(name))
    CONTEXT = str(name) if taken else None
    return CONTEXT


def in_context(config: Optional[str]) -> bool:
    """``config`` is the context's file (``dfr --config NAME`` gave it): its commands are ``dfr
    --config NAME …``, where another file's are the program's own (or said in prose)."""
    return CONTEXT is not None and config is not None and os.path.abspath(config) == context_file(CONTEXT)


def _program_forms(name: str) -> tuple[str, ...]:
    """The program's own command lines for the context's file: as the service user
    (``program_command``) and as the caller (``layers.write_commands``)."""
    file = quote(context_file(name))
    return (" ".join(["sudo -u dfr", f"DFR_STATE_DIR={STATE_DIR}", f"DFR_ENV_FILE={ENV_FILE}", BINARY, file]),
            f"{BINARY} {file}")


def shown(text: str) -> str:
    """A command line as a screen prints it (D12): as it is without a context; under one, a ``dfr``
    command is ``dfr --config NAME …`` (not a word of ``SERVICE_ONLY``, nor ``configure
    --rehearsal``, nor one that names its context already), and the program's own form for the
    context's file is that short form too. Any other line (an admin shell's, ``sudo …``, ``cd …
    && dfr …``) is as it is."""
    if CONTEXT is None:
        return text
    head = f"dfr --config {CONTEXT}"
    for form in _program_forms(CONTEXT):
        if text == form or text.startswith(form + " "):
            return head + text[len(form):]
    if text == "dfr":
        return head
    if text.startswith("dfr "):
        rest = text[4:]
        first = rest.split(" ", 1)[0]
        if first in SERVICE_START:
            # Its foreground run, which asks first (the wrapper runs start as dfr, which refuses it).
            return f"{head} run"
        if first not in SERVICE_ONLY and first != "--config" and not first.startswith("--config=") \
                and not rest.startswith(_SERVICE_FORMS):
            return f"{head} {rest}"
    return text


def in_rehearsal(commands: Sequence[Command]) -> tuple[list[Command], list[str]]:
    """Under a context: ``commands`` without those a rehearsal has no command for, and what to do
    in their place (``FOREGROUND_STOP``, ``FOREGROUND_LOG``): ``dfr stop`` and ``dfr disable``
    (its run is in the foreground), ``dfr logs`` but ``--activity`` (its run logs to its terminal).
    Without a context, as they are."""
    if CONTEXT is None:
        return list(commands), []
    kept: list[Command] = []
    notes: list[str] = []
    for command in commands:
        words = command.text.split()
        rest = without_context(words[1:]) if words[:1] == ["dfr"] else []
        if rest:
            first = rest[0]
            if first in SERVICE_STOP:
                notes.append(FOREGROUND_STOP)
                continue
            if first == "logs" and "--activity" not in rest:
                notes.append(FOREGROUND_LOG)
                continue
        kept.append(command)
    return kept, list(dict.fromkeys(notes))


def without_context(words: Sequence[str]) -> list[str]:
    """``dfr``'s words after a leading ``--config NAME`` (or ``--config=NAME``): the command's own,
    as the program gets them from the wrapper."""
    words = list(words)
    if words[:1] == ["--config"]:
        return words[2:]
    if words and words[0].startswith("--config="):
        return words[1:]
    return words


def joined(commands: Sequence[Command]) -> str:
    """``a, then b``: for channels that cannot hold the field (log fields); never for screens."""
    return ", then ".join(command.text for command in commands)


def _words(text: str, *, substitutions: bool = False) -> list[str]:
    """The words of a command line, split at spaces outside quotes (a quoted part stays whole).
    With ``substitutions`` a command substitution stays whole too (``$(date -u +%Y%m%d-%H%M)``,
    a part of the word it is in): wrap_command does not cut a line inside one (UX-13 of batch A's
    review: configure's ``D=`` line, broken after ``$(date``). The checks that read a command's
    words (``problems``) take them as before."""
    words: list[str] = []
    current: list[str] = []
    quoting: Optional[str] = None
    escaped = False
    depth = 0
    for char in text:
        if escaped:
            escaped = False
        elif char == "\\" and quoting != "'":
            escaped = True
        elif quoting:
            quoting = None if char == quoting else quoting
        elif char in "'\"":
            quoting = char
        elif substitutions and char == "(" and (depth or current[-1:] == ["$"]):
            depth += 1
        elif substitutions and char == ")" and depth:
            depth -= 1
        elif char == " " and not depth:
            if current:
                words.append("".join(current))
                current = []
            continue
        current.append(char)
    if current:
        words.append("".join(current))
    return words


# The programs that read the terminal whatever they are given: a pager, an editor, bash's read (a
# password typed), and those that redraw it until Ctrl-C.
_READERS = frozenset(["less", "more", "most", "view", "vi", "vim", "nvim", "nano", "emacs", "sudoedit", "visudo",
                      "read", "man", "top", "htop", "watch"])
# systemctl's subcommands that page their output (systemd's pager, less) without --no-pager, and
# edit, which opens an editor.
_SYSTEMCTL_PAGED = frozenset(["status", "cat", "show", "help", "list-units", "list-unit-files", "list-timers",
                              "list-dependencies", "list-jobs", "list-sockets"])
# What starts a word that is a shell keyword or a grouping before a command (a block's bash).
_SHELL_KEYWORDS = frozenset(["if", "then", "else", "elif", "fi", "do", "done", "while", "until", "!", "{", "}",
                             "(", ")", "time"])
_ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
# A redirection of standard output into a file (``> config.yaml``, ``>> log``, ``&> out``): no
# pager pages there. ``2>`` and ``>&2`` keep it on the terminal.
_STDOUT_AWAY = re.compile(r"(?:1|&)?>>?(?!&)\S*")
# The options of sudo that take a value.
_SUDO_VALUES = frozenset(["-u", "--user", "-g", "--group", "-C", "--close-from", "-h", "--host", "-p", "--prompt",
                          "-r", "--role", "-t", "--type", "-D", "--chdir"])
# The programs that run the command after them (their options first, timeout's duration too):
# the command is what reads the terminal, or not. exec runs it in the shell's place, so the
# lines pasted after it are the command's.
_WRAPPERS = frozenset(["nohup", "exec", "command", "nice", "stdbuf", "timeout"])
# The wrappers' options that take a value as the next word.
_WRAPPER_VALUES = frozenset(["-n", "--adjustment", "-s", "--signal", "-k", "--kill-after", "-i", "-o", "-e"])
# A placeholder a person fills in (``<ISO time>``, ``<id>``, ``"<why you roll back>"``): a word,
# not a redirection of standard input. It starts with a letter, holds no slash (``</dev/null``
# is a redirection) and does not end in a space.
_PLACEHOLDER = re.compile(r"(?<![<\w$])<[A-Za-z][^<>/'\"]*(?<!\s)>")
# git's subcommands that ask for a user name and a password (a token) over HTTPS, and those that
# page their output (git's pager, less) without --no-pager.
_GIT_ASKS = frozenset(["clone", "pull", "fetch", "push", "ls-remote"])
_GIT_PAGED = frozenset(["log", "diff", "show", "blame", "shortlog", "grep", "reflog", "help"])


def _simple_commands(text: str) -> list[tuple[list[str], bool]]:
    """The simple commands of a shell line (``a && b; c | d``), split at its operators, each with
    whether its output goes into a pipe; a comment (a word that starts with ``#``) ends the line."""
    words: list[str] = []
    for word in _words(text):
        if word.startswith("#"):
            break                               # a comment to the line's end: nothing it runs
        if len(word) > 1 and word.endswith(";") and word[-2] not in "\\;":
            words += [word[:-1], ";"]           # "false;", "then;": the ; ends a command too
        else:
            words.append(word)
    commands: list[tuple[list[str], bool]] = [([], False)]
    for word in words:
        if word in ("&&", "||", ";", "&", "|", ";;"):
            if word == "|":
                commands[-1] = (commands[-1][0], True)
            commands.append(([], False))
        else:
            commands[-1][0].append(word)
    return [(found, piped) for found, piped in commands if found]


def _unquoted(word: str) -> str:
    """A word in quotes as the command gets it (``"<why you roll back>"``); any other as it is."""
    return word[1:-1] if len(word) > 1 and word[0] == word[-1] and word[0] in "'\"" else word


def _command_asks(words: list[str], piped: bool) -> bool:
    """``_asks``'s test of one simple command (its words, whether its output goes into a pipe)."""
    while words and words[0] in _SHELL_KEYWORDS:
        words = words[1:]
    env: dict[str, str] = {}
    while words and _ASSIGNMENT.match(words[0]):
        name, _, value = words[0].partition("=")
        if "$(" in value or "`" in value:
            return False                        # a command's output into a variable: no terminal
        env[name], words = _unquoted(value), words[1:]
    if words[:1] == ["sudo"]:
        i = 1
        while i < len(words) and words[i].startswith("-"):
            if words[i] in ("-e", "--edit"):
                return True                     # sudoedit
            i += 2 if words[i] in _SUDO_VALUES else 1
        words = words[i:]
        while words and _ASSIGNMENT.match(words[0]):
            words = words[1:]
    if words[:1] == ["env"]:
        for word in words[1:]:
            if _ASSIGNMENT.match(word):
                name, _, value = word.partition("=")
                env[name] = _unquoted(value)
        words = [word for word in words[1:] if not _ASSIGNMENT.match(word)]
    while words and words[0] in _WRAPPERS:
        wrapper, words = words[0], words[1:]
        while words and words[0].startswith("-"):
            words = words[2:] if words[0] in _WRAPPER_VALUES else words[1:]
        if wrapper == "timeout" and words:
            words = words[1:]                   # its duration
    if not words:
        return False
    away = piped or any(_STDOUT_AWAY.fullmatch(word) for word in words[1:])
    if any(word == "<" or word.startswith("<") and not word.startswith(("<<", "<(")) for word in words[1:]):
        return False                            # its input is a file, not the terminal
    name = words[0].rsplit("/", 1)[-1]
    if name == "dfr" or name == PurePosixPath(BINARY).name:
        rest = without_context(words[1:]) if name == "dfr" else words[1:]
        if name != "dfr" and rest and not rest[0].startswith("-"):
            rest = rest[1:]                     # the program's configuration file comes first
        from .cli.surface import holds_terminal     # here, not at the top: this module stays light

        return holds_terminal([_unquoted(word) for word in rest], piped=away)
    if re.fullmatch(r"dfr-run(?:-\S+)?", name):
        return "--yes" not in words
    if name in _READERS:
        return True
    if name == "systemctl":
        verbs = [word for word in words[1:] if not word.startswith("-")]
        if verbs[:1] == ["edit"]:
            return True
        return bool(verbs) and verbs[0] in _SYSTEMCTL_PAGED and "--no-pager" not in words and not away
    if name == "journalctl":
        follows = any(word in ("-f", "--follow") for word in words)
        return follows or "--no-pager" not in words and not away
    if name in ("psql", "mysql"):
        return not any(word in ("-c", "--command", "-e", "--execute", "-f", "--file")
                       or word.startswith(("--command=", "--execute=", "--file=")) for word in words[1:])
    if name == "aws":
        verbs = [word for word in words[1:] if not word.startswith("-")]
        if verbs[:2] == ["ssm", "start-session"]:
            return True                         # a session
        if verbs[:1] == ["configure"]:
            return verbs[1:2] in ([], ["sso"])  # its questions; set, get and list only print
        if verbs[:2] == ["logs", "tail"] and any(word in ("-f", "--follow") for word in words):
            return True                         # until Ctrl-C
        # AWS CLI v2 pages whatever it prints on a terminal (less, which quits at once when it fits
        # one screen) unless --no-cli-pager or AWS_PAGER empty: a mutating call's answer too (the
        # DBCluster that modify-db-cluster returns is longer than a screen) waits for keys. A
        # waiter (wait) prints nothing.
        paged = "--no-cli-pager" not in words and env.get("AWS_PAGER", "-") != "" and not away
        return paged and verbs[1:2] != ["wait"]
    if name == "git":
        verbs = [word for word in words[1:] if not word.startswith("-")]
        if verbs[:1] and verbs[0] in _GIT_ASKS:
            return env.get("GIT_TERMINAL_PROMPT") != "0"     # the user name and the token, over HTTPS
        return bool(verbs) and verbs[0] in _GIT_PAGED and not {"--no-pager", "-P"} & set(words) and not away
    if name == "tail":
        return any(word in ("-f", "-F", "--follow") or word.startswith("--follow=") for word in words)
    if name == "passwd":
        return True
    if name in ("bash", "sh") and len(words) > 1 and re.fullmatch(r"dfr-teardown\S*\.sh", words[1]):
        return env.get("TEARDOWN") != "yes"
    return False


def asks(command: Command) -> bool:
    """Whether ``command``, pasted in a terminal as printed, reads the terminal before it is done,
    or holds it until Ctrl-C: a question (a write's word, ``./dfr-run``'s yes, the teardown
    script's, git's user name over HTTPS), a password (``dfr config set-password``, bash's read),
    a pager (``dfr logs``, less, systemctl's, git's, whatever the AWS CLI prints without
    ``--no-cli-pager``), an editor (``sudoedit``), a SQL session (``dfr shell`` without ``-c``),
    or what holds it until Ctrl-C (``dfr status --watch``, ``dfr logs -f``, ``tail -f``); behind
    sudo, env, nohup, exec, command, nice, stdbuf or timeout as well. A ``<placeholder>`` is a
    word to fill in, not a redirection; a comment runs nothing.
    ``dfr``'s commands, and the program's in a rehearsal's form, as ``cli.surface.holds_terminal``
    says.

    Pasted with lines after it in one block, such a command takes them as its answer or its keys
    in a shell that reads a paste line by line (no bracketed paste: macOS's /bin/bash 3.2, bash
    before 5.1); with bracketed paste (zsh, bash 5.1 and later) they run after it whatever it was
    answered. So it is always the last line of its block: the commands after it go under
    ``then:`` (``cli.output.steps``; the first such fix, dfr-fetch's less and its run line, the
    packed transport's OPV-1). ``Command.confirmed`` commands carry their flag, and ask only when
    the flag does not cover what they read (a SQL session)."""
    text = _PLACEHOLDER.sub("_", command.text)
    return any(_command_asks(words, piped) for words, piped in _simple_commands(text))


# An operator or a redirection standing alone as a word (``&&``, ``||``, ``|``, ``;``, ``>``,
# ``2>&1``): wrap_command keeps it on the line of the word before it (H15).
_OPERATOR = re.compile(r"(?:&&|\|\|?|;|\d*(?:>>?|<)(?:&\d+)?)")
# The options whose value is the next word: wrap_command keeps the value on the option's line
# (``--confirm-target reporting-db``, G06), never the option at a line's end and its value below.
_VALUED = frozenset({"--confirm-target", "--tables", "--reason", "--since"})


def wrap_command(text: str, *, width: int = 76, indent: int = 4, more: int = 2) -> list[str]:
    """A command's lines (R5): at ``indent``, wrapped at spaces outside quotes so that no line is
    longer than ``width``; every line but the last ends in `` \\``, and continuation lines are at
    ``indent + more``. A single word longer than the line stays whole on a line of its own, and a
    command substitution is a part of its word (``_words``).

    An operator or a redirection (``_OPERATOR``) stays on the line of the word before it, so no
    continuation line starts with one: read as a command of its own (a backslash lost on the
    way), it would change what runs (H15). The 72-column bootstrap block of the 2026-12-07
    hands-on test's rename put ``&& ./dfr-run`` first on a line for a long rehearsal name. An
    option that takes a value (``_VALUED``) and its value are one word when the two fit a
    continuation line with its `` \\``: the break comes before the option (G06), and a value too
    long for that stays a word of its own, alone on its line. Where the line breaks moves only:
    what runs is the same. A command that fits, or breaks elsewhere, is wrapped as before. Widths
    are terminal cells (``cli.output.cells``: a Hangul table name takes 2 a character, V2-16). A
    ``dfr`` command is printed in the rehearsal context's form (``shown``, D12 of batch D): every
    screen's commands pass here."""
    from .cli.output import cells       # here, not at the top: this module stays light

    words: list[str] = []
    for word in _words(shown(text), substitutions=True):
        if words and _OPERATOR.fullmatch(word):
            words[-1] += " " + word
        elif (words and words[-1] in _VALUED and not word.startswith("-")
              and cells(" " * (indent + more) + words[-1] + " " + word) + 2 <= width):
            words[-1] += " " + word
        else:
            words.append(word)
    lines: list[str] = []
    line, filled = " " * indent, False
    for position, word in enumerate(words):
        last = position == len(words) - 1
        candidate = f"{line} {word}" if filled else line + word
        if not filled or cells(candidate) + (0 if last else 2) <= width:
            line, filled = candidate, True
            continue
        lines.append(line + " \\")
        line = " " * (indent + more) + word
    lines.append(line)
    return lines


# Values only a person knows: left in printed commands on purpose. <security-group-id>: the
# clone's stop when the host has no security group of its own. <key>=<value>: the form dfr config
# names for a word close to set (the 2026-12-07 output review, finding CFG-3). <original>: the
# cluster a rehearsal's clone is made from, when config.yaml names none (configure_cmd). <your
# SQL> and <SQL 1>; <SQL 2>: the SQL of dfr shell's usage errors' fixes (G12-16), the person's own,
# which is right above or one up-arrow away; never their SQL echoed (a password literal in it).
# <form>: the one dfr-fetch and dfr-run name in their next: after a form the host does not have
# (a typo); <instance-id>: the host's, in the line of a dfr-fetch printed off the host.
OPERATOR_PLACEHOLDERS = ("<why you roll back>", "<why you unfreeze>", "<sns-topic-arn>", "<cut over time>",
                         "<security-group-id>", "<key>", "<value>", "<original>", "<your SQL>",
                         "<SQL 1>; <SQL 2>", "<form>", "<instance-id>")


def script_names(form: str, config: Optional[str]) -> tuple[str, str]:
    """The script's and the log's file names: dfr-prepare.sh and prepare.log, dfr-clone.sh and
    clone.log; with another configuration than the service's, its name after the form's."""
    base = _form(form) + _stem(config)
    return f"dfr-{base}.sh", f"{base}.log"


# The characters no shell reads, the only ones a configuration's path may have (plain_path).
PLAIN_WORD = re.compile(r"[\w%+=:,./-]+", re.ASCII)


def plain_path(path: str) -> str:
    """A configuration's path, as the admin shell's commands and scripts hold it as it is: in the
    blocks pasted there (``F=<path>``, ``> dfr-prepare-<stem>.sh``), in the commands it runs (``put
    dfr-fetch-<stem>``, ``./dfr-run clone-<stem>``), in the one sent to the host through Session
    Manager (``sudo -u dfr <binary> <path>``), in comments and messages. So only the characters no
    shell reads (``PLAIN_WORD``); anything else is refused before a block or a script is printed
    (finding F1), as a ReplicatorError (exit 2) that the command prints as its error. errors.py
    imports this module, so the error is imported here, when a path is refused."""
    if PLAIN_WORD.fullmatch(path):
        return path
    from .errors import ReplicatorError
    from .exit_codes import ExitCode

    raise ReplicatorError(f"the configuration's path {path!r} cannot go into the admin shell's commands",
                          why="its name has characters a shell reads (a space, a quote, $ and the like)",
                          action="give the file a name of letters, digits and . _ - only, then run the command "
                                 "again", exit_code=ExitCode.CONFIG_ERROR)


# The bootstrap and tools-only blocks' wrapped commands: at most 72 columns, so that dfr alone and
# dfr configure print them at the commands' indent of 4 within 76 (H15). dfr-prepare.sh, the name
# since the 2026-12-07 hands-on test, made a rehearsal's last line 75 (configure then printed the
# block at column 0).
BLOCK_WIDTH = 72
# What the admin shell's blocks say when no whole script came, after the cause's own error (if
# any). The 2026-12-07 hands-on test pasted the bootstrap block with an expired token: it printed
# five errors for that one cause (send-command's ExpiredTokenException, three "--command-id:
# expected one argument" from the lines after it, "dfr-setup.sh is incomplete", then "no such file
# or directory: ./dfr-run"), and bash ran a script cut short. Without the script's name, so that it
# fits a rehearsal's block too. Since the 2026-12-18 redesign (canonical 2) a line 1 of its own,
# with the closed list's lead: the block prints it only when no refusal of its own (``W``) did.
NOTHING_CAME = "stopped: no whole script came from the host"
# The tools-only block's dfr setup option (hidden): the same preparation script, but its activity
# line is the tools' (activity.TOOLS_FORM), not a preparation's. Pasted between a teardown's two
# parts, a bare dfr setup's line ended the record: dfr then gave a new clone, then the preparation,
# before and after the AWS part (the review of V1-V7, F1). The blocks of tools 4 and before send
# it; this version's send ``TOOLS_WORDS``.
TOOLS_ONLY = "--tools-only"
# The tools-only block's words since tools 5, for ``setup --tools-only``, which with ``PACKED``
# after it made the block's line 78 columns for the service and 79 for a rehearsal, past
# BLOCK_WIDTH (benchmark rank 15). A machine's word then (an alias, listed nowhere); since batch C
# (benchmark rank 7 (a)) a form of dfr setup's own, in its help: typed on the host's terminal it
# prints this block, for a new admin shell (commands._tools_screen).
TOOLS_WORDS = "setup tools"
# The option the admin shell's blocks and dfr-fetch ask the host's scripts with (hidden, a
# machine's): the script gzip -9 then base64 in lines of 76 (setup_cmd.packed), about half its
# size, which Session Manager's 24,000-character cut no longer binds (benchmark rank 15). The
# admin shell keeps the script only when gunzip unpacked it: gzip's CRC-32 and length turn a cut
# or a changed byte into a failure; then ``# dfr-end`` is checked on what it unpacked. The saved
# script is the same readable bash: only the wire changes.
PACKED = "--packed"
# Each block's line before its fetch: the decode's stderr goes to /dev/null (one error for one
# cause, then NOTHING_CAME), so a shell without gunzip would end in a bare NOTHING_CAME (P1 of the
# packed transport's review). 71 columns, within BLOCK_WIDTH.
GUNZIP_CHECK = 'command -v gunzip > /dev/null || echo "gunzip is missing: install gzip"'
# The admin shell's AWS CLI, asked before a block fetches anything whether it has the DSQL CDC
# stream commands (other34 of the 2026-12-09 CLI benchmark, D44): the preparation's, the stream's
# and the teardown's scripts call aws dsql, which an AWS CLI v2 older than those commands refuses
# deep in the run ("Invalid choice"). --generate-cli-skeleton makes no AWS call and needs neither
# credentials nor a Region. Not in the tools-only block or the clone's (neither script calls aws
# dsql), nor in the teardown script itself: its plan reads aws dsql list-streams before any delete,
# so an old CLI stops there with nothing deleted. Its lines within BLOCK_WIDTH, then NOTHING_CAME.
PROBE_FORMS = ("prepare", "stream", "teardown")
CLI_PROBE = ("elif ! aws dsql create-stream \\", "  --generate-cli-skeleton > /dev/null 2>&1; then")
# A shell without the AWS CLI at all fails the probe too: its words fit both (the review of batch D,
# D-UX-11; a printed block's, no bytes on the wire). One line with its one action after the ";"
# (a pasted block prints no next:), kept in W and printed by the block's last line (canonical 2).
OLD_CLI = "refused: this AWS CLI has no aws dsql create-stream; update it"
# The replicator's install directory (deploy/install.sh's VENV): a block that finds it is pasted
# on the host, where its send-command fails with AccessDenied for the host's own role, which read
# as a permission to grant it (the benchmark review of 2026-12-09, rank 12 (2), quick win 14). The
# directory, not /usr/local/bin/dfr: a PC may have another program of that name, and the test fits
# BLOCK_WIDTH. Read when a block is made (a test points it at a directory of its own).
HOST_MARK = "/opt/dsql-fallback-replicator"
# What the block says there instead of fetching (within BLOCK_WIDTH as its W= line), in place of
# NOTHING_CAME: one line 1 with its action (canonical 2; G03-bootstrap-wrong-shell).
ON_THE_HOST = "refused: this is the replicator host; paste it in the admin shell"
# What the block says in place of AWS's own error when send-command is refused for expired
# credentials (the 2026-12-19 retest, problem 18): the likeliest stop of a paste after ada's hour,
# one line 1 with its action (canonical 2), as the scripts' "refused: this shell's AWS credentials
# expired". AWS's answer stays in ~/dfr-setup/dfr-fetch.err; any other refusal is shown folded to
# 76 columns (it was one line of about 149), then NOTHING_CAME.
EXPIRED = "refused: this shell's AWS credentials expired; renew them"
# The block's live line while the host prints the script (problem 22: up to the waiter's 1m 40s of
# silence after the paste; conventions §5), as dfr-fetch's: on stderr when it is a terminal only
# (none without one), taken away (``\\033[K``) once the waiter returns, so the host's empty stderr
# line and the preview come after it.
BLOCK_WAIT = "  ◌ getting the {} from the host, up to 1m 40s"


def _block_lines(text: str, indent: int) -> list[str]:
    """One command of a block, wrapped within ``BLOCK_WIDTH`` at ``indent``, continued at +2."""
    return wrap_command(text, width=BLOCK_WIDTH, indent=indent)


def _and_lines(first: str, second: str, *, indent: int) -> list[str]:
    """``first && second`` on one line when it fits, else broken after the ``&&`` (``second`` on a
    line of its own at +2, as every continuation): ``./dfr-run`` is not parted from its name, and
    no line starts with the operator (H15). The ``first &&`` part is wrapped 2 columns narrower,
    room for the `` \\`` its last line gets: wrapped at ``BLOCK_WIDTH``, a rehearsal stem of 27 or
    28 characters made that line 73 or 74 (dfr alone then printed it at 77, and configure dropped
    the block to column 0), found by the review of the first-failure change."""
    one = _block_lines(f"{first} && {second}", indent)
    if len(one) == 1:
        return one
    head = wrap_command(f"{first} &&", width=BLOCK_WIDTH - 2, indent=indent)    # room for the " \\" below
    return [*head[:-1], head[-1] + " \\", *wrap_command(second, width=BLOCK_WIDTH, indent=indent + 2, more=0)]


def _fetch_lines(instance_id: Optional[str], region: Optional[str], config: Optional[str], *,
                 tools_only: bool = False, probe: bool = False) -> list[str]:
    """The lines that print the preparation script on the replicator host through Session
    Manager, packed (``PACKED``), and save it unpacked, stopping at the first failure (the
    2026-12-07 hands-on test, ``NOTHING_CAME``). A configuration other than the service's is named
    as it is (``F=<path>``, the script's name): refused unless plain (``plain_path``). The
    preparation only since batch C: another form's block writes the tools from it, then runs
    ``./dfr-run FORM``, which fetches that form itself (``admin_shell_setup``).

    - The first line removes a copy saved before: nothing after a failure can run it, and ``>``
      saves the new one in a shell with noclobber too (there an earlier whole copy stayed, passed
      the check and ran: the judges of that test found it). One cause is not stopped, as it was
      not before: a mkdir or cd that fails (a home that is not writable) leaves the rest to run in
      the current directory, after the shell's own error (an edge case its review left as it is).
    - ``GUNZIP_CHECK`` before the fetch: a shell without gunzip says so, since the decode's
      stderr goes to /dev/null.
    - The fetch is one ``if`` on send-command's command id: refused, nothing else runs. Its error
      goes to ``dfr-fetch.err``, written with ``2>|`` (noclobber would keep an earlier one):
      expired credentials are ``EXPIRED`` (kept in ``W``, the block's line 1), any other refusal
      is shown folded to 76 columns (the 2026-12-19 retest, problem 18). It ends at the block's first ``fi``: pasting the block up to there gets the script
      without running it (F6, read it first).
    - While the host prints the script, one live line on a terminal's stderr (``BLOCK_WAIT`` in
      ``L``, problem 22), taken away once the waiter returns.
    - Its first arm is the replicator host's (``HOST_MARK`` there): pasted on the host, the block
      keeps where it belongs (``ON_THE_HOST``) in ``W`` and asks AWS nothing, so the host's role
      is never named in an AccessDenied that reads as a permission to grant it; the block's last
      line says ``W`` in place of ``NOTHING_CAME``.
    - The waiter's stderr is dropped, as dfr-fetch drops it: it fails whenever the host's command
      did, and the host's own error, StandardErrorContent, is printed instead. A host that did not
      answer in time (the waiter gives up after about 100 seconds) leaves ``NOTHING_CAME`` alone,
      which the guide explains.
    - The packed text goes into ``O``; ``&&`` after it: a refused GetCommandInvocation is said once.
    - The AWS CLI prints the host's empty stderr as an empty line, which the block keeps: the tools
      line follows it (``dfr-fetch and dfr-run written in ~/dfr-setup``), and the guide quotes that
      block. Before batch C another form's block dropped it (``awk 'NF{p=1}p'``), since dfr-run
      opened its screen next (L3 of the review of 2026-12-08); now the tools line is between them.
    - The decode: ``S=$(... | base64 --decode | gunzip -c)``, both decoders' stderr to /dev/null,
      and the script is written only when gunzip succeeded (the status of ``$(...)`` is its last
      command's: no pipefail, which would stay set in the person's shell). gunzip fails for
      anything but the whole payload: not gzip (an older host's empty output, an error, ``None``),
      cut anywhere, its trailer included, or any byte changed (CRC-32). base64's status is not
      looked at: a payload it could not decode is short or empty for gunzip. A whole payload with
      other text after it is saved (GNU base64 stops at it, the CRC verified what came) or refused
      (a Mac's base64 decodes it, gunzip sees trailing garbage): both safe. So the file is never
      on disk partly written. ``printf '%s\\n'`` gives back the one newline ``$(...)`` took. The
      save goes through ``_and_lines``: a long name on a line of its own after ``>``.
    - ``tools_only``: the tools-only block's, ``dfr setup tools --packed`` (``TOOLS_WORDS``); else
      ``dfr setup --packed``: dfr setup alone prints the preparation on every host version (one
      before the 2026-12-07 rename knows no prepare form), and its activity line keeps the words it
      always had.
    - ``probe`` (``PROBE_FORMS``' blocks): an arm after the host's, ``CLI_PROBE``, that says
      keeps ``OLD_CLI`` in ``W`` and fetches nothing when this AWS CLI has no ``aws dsql
      create-stream``: the last line says it in place of ``NOTHING_CAME``."""
    instance = instance_id or "<instance-id>"
    where = region or "<region>"
    script, _ = script_names("prepare", config)
    words = f"{TOOLS_WORDS if tools_only else 'setup'} {PACKED}"
    if config and config != HOST_CONFIG:
        given = [f"B={BINARY}", f"F={plain_path(config)}"]
        value = f'"commands=[\\"sudo -u dfr $B $F {words}\\"]"'
    else:
        given = []
        value = f"'commands=[\"/usr/local/bin/dfr {words}\"]'"
    # One word: past BLOCK_WIDTH (none of these words today: the teardown's form passed it when
    # every form had its own fetch) on a line of its own.
    parameters = [f"  --parameters {value} \\"]
    if len(parameters[0]) > BLOCK_WIDTH:
        parameters = ["  --parameters \\", f"  {value} \\"]
    return [
        *_and_lines("mkdir -p ~/dfr-setup && cd ~/dfr-setup", f"rm -f {script}", indent=0),
        # W: the block's own refusal, said by its last line; emptied first, so that a second paste
        # in the same shell never says an earlier one (canonical 2).
        f"I={instance} R={where} W=",
        *given,
        GUNZIP_CHECK,
        f"if [ -d {HOST_MARK} ]; then",
        f'  W="{ON_THE_HOST}"',
        *([*CLI_PROBE, f'  W="{OLD_CLI}"'] if probe else []),
        "elif C=$(aws ssm send-command --region $R --instance-ids $I \\",
        "  --document-name AWS-RunShellScript \\",
        *parameters,
        # >|: a shell with noclobber would keep an earlier paste's file (dfr-fetch writes it too),
        # never run send-command, and say what that file holds.
        "  --query Command.CommandId --output text 2>| dfr-fetch.err); then",
        # Plain, not painted as the live lines (the retest guide check of 2026-12-21): no time
        # ticks on it, it is printed once, and a color would put NO_COLOR and TERM checks in the
        # pasted block.
        f"  L='{BLOCK_WAIT.format('tools' if tools_only else 'prepare script')}'",
        "  [ -t 2 ] && printf '%s\\r' \"$L\" >&2",
        "  aws ssm wait command-executed --region $R --command-id $C \\",
        "    --instance-id $I 2> /dev/null; [ -t 2 ] && printf '\\033[K' >&2",
        "  O=$(aws ssm get-command-invocation --region $R --command-id $C \\",
        "    --instance-id $I --query StandardOutputContent \\",
        "    --output text) &&",
        "  aws ssm get-command-invocation --region $R --command-id $C \\",
        "    --instance-id $I --query StandardErrorContent \\",
        "    --output text --no-cli-pager",
        "  S=$(printf '%s\\n' \"$O\" | base64 --decode 2> /dev/null |",
        *_and_lines("gunzip -c 2> /dev/null)", f"printf '%s\\n' \"$S\" > {script}", indent=4),
        # send-command refused: expired credentials are W (EXPIRED); any other answer is shown.
        "elif grep -qE 'xpiredToken|has expired' dfr-fetch.err; then",
        f'  W="{EXPIRED}"',
        "else fold -s -w 76 dfr-fetch.err",
        "fi",
    ]


def _if_whole(script: str, first: str, then: Optional[str] = None) -> list[str]:
    """The block's end: one ``if`` that runs ``first`` (``&& then``) only when the script came whole
    (its last line ends in ``dfr-end``), else prints the block's own refusal (``W``: on the host,
    an AWS CLI without aws dsql) or ``NOTHING_CAME``, one line 1, and leaves status 1. The
    script is absent after an error on the host, a refused fetch or a transfer that did not unpack
    (``-s``: grep says nothing of it): none of them runs (before the 2026-12-07 hands-on test bash
    ran a cut one). Read first (F6): the block up to its first ``fi``, the script, then the rest,
    from this ``if``."""
    run = _and_lines(first, then, indent=2) if then else _block_lines(first, 2)
    test = f"if grep -qs 'dfr-end$' {script}; then"
    # Too long, it breaks before the script's name, never between "; then" and the name.
    test_lines = [test] if len(test) <= BLOCK_WIDTH else ["if grep -qs 'dfr-end$' \\", f"  {script}; then"]
    return [*test_lines, *run, f'else echo "${{W:-{NOTHING_CAME}}}"; false; fi']


def admin_shell_setup(instance_id: Optional[str], region: Optional[str], form: str = "prepare",
                      config: Optional[str] = None) -> list[str]:
    """The bootstrap block (S24, §4.3): the admin shell's commands that print the preparation
    script on the replicator host through Session Manager (no SSH, no file to copy), packed, and
    save it as ``dfr-prepare.sh``, then write dfr-fetch and dfr-run from it (``DFR_TOOLS_ONLY=yes``)
    and run it through ``./dfr-run prepare --local``, which shows the script's values and asks: one
    fetch. AWS CloudShell or a workstation with admin credentials runs them; the host itself has no
    permission to create the resources. ``config``: a configuration other than the service's (a
    rehearsal's), printed by the replicator itself as the service user.

    Another ``form`` (clone, stream, teardown: what ``dfr setup FORM`` typed on the host's terminal
    shows): the tools-only block, whose last ``if`` runs ``./dfr-run FORM`` once the tools are
    written (benchmark rank 7 (b), batch C). ``./dfr-run FORM`` fetches a fresh copy of the form
    and shows it before it asks: no ``--local``. Before, the block fetched the form and ran
    ``./dfr-run FORM --local`` with the tools already in ~/dfr-setup, which a new admin shell (an
    empty machine, CloudShell in another Region) does not have: exit 127. Writing the tools here
    reopens rule 9's F3 narrowly (these blocks did not check the tools; now they write this host's),
    with no tools check added: the block writes them every time.

    The block stops at its first failure (the 2026-12-07 hands-on test): the cause's own error,
    then ``NOTHING_CAME``, and status 1; a copy saved before is removed first, and only a script
    that came whole runs (``_fetch_lines``, ``_if_whole``). Its wrapped commands are within
    ``BLOCK_WIDTH``, continued at +2; no line starts with an operator (H15).

    A host older than the block (no ``--packed``) is refused on purpose: its argparse error, then
    ``NOTHING_CAME``. A host that answers ``--packed`` writes tools 5 or later, so the tools-2
    fallback of the review of 2026-12-08 (M1, ``./dfr-run setup`` for a host before the rename)
    is gone with it (STYLE rule 9).

    The preparation's, the stream's and the teardown's (``PROBE_FORMS``) first ask this AWS CLI
    whether it has ``aws dsql create-stream`` (``CLI_PROBE``, D44); the clone's does not."""
    name = script_names(form, config)[1].removesuffix(".log")
    if form != "prepare":
        return admin_shell_tools(instance_id, region, config, then=f"./dfr-run {name}", probe=form in PROBE_FORMS)
    script, _ = script_names(form, config)
    return [*_fetch_lines(instance_id, region, config, probe=True),
            *_if_whole(script, f"DFR_TOOLS_ONLY=yes bash {script}", f"./dfr-run {name} --local")]


def admin_shell_tools(instance_id: Optional[str], region: Optional[str], config: Optional[str] = None, *,
                      then: Optional[str] = None, probe: bool = False) -> list[str]:
    """The tools-only block (S35): the bootstrap block that only writes dfr-fetch and dfr-run
    again from the host's preparation script, for an admin shell whose tools are older than the
    host's (``dfr`` prints it before the admin-shell command), or for a new admin shell (``dfr
    setup tools`` on the host's terminal). Its last ``if`` runs ``DFR_TOOLS_ONLY=yes bash
    dfr-prepare.sh`` when the script came whole; nothing is created. It stops at its first failure
    as the bootstrap block does. The host prints the preparation for ``dfr setup tools --packed``
    (``TOOLS_WORDS``), whose activity line notes the tools but is no preparation: it does not end a
    teardown's record (the review of V1-V7, F1). ``then``: what that ``if`` runs once the tools are
    written (``./dfr-run clone``, ``admin_shell_setup``), after ``&&``: within that last ``if``,
    so a command that asks is the block's last statement (STYLE rule 24's OPV-1). ``probe``: the
    AWS CLI's ``CLI_PROBE`` first (``admin_shell_setup``'s stream and teardown); the tools alone
    need no ``aws dsql``."""
    script, _ = script_names("prepare", config)
    return [*_fetch_lines(instance_id, region, config, tools_only=True, probe=probe),
            *_if_whole(script, f"DFR_TOOLS_ONLY=yes bash {script}", then)]


def admin_shell_run(form: str = "prepare", config: Optional[str] = None, env: str = "",
                    script: Optional[str] = None) -> str:
    """Run the script it got, keeping its output: prepare.log, or clone.log on the cut over day. It
    refuses a script that did not come whole (no ``dfr-end`` last line), and its exit status is
    the script's, not tee's (pipefail, in a subshell: zsh on a Mac and bash in CloudShell).
    ``env``: assignments for the script only (``CUTOVER_AT=...``), inside the subshell: before
    grep they would reach grep alone. ``script``: another name for it (the script's own ``$0``)."""
    name, log = script_names(form, config)
    name = script or name
    given = f"{env} " if env else ""
    return (f"grep -q 'dfr-end$' {name} && (set -o pipefail; {given}AWS_DEFAULT_OUTPUT=json bash {name} 2>&1 "
            f"| tee {log})")


ADMIN_SHELL_RUN = admin_shell_run()


def admin_shell_run_lines(form: str = "prepare", config: Optional[str] = None, env: str = "",
                          script: Optional[str] = None) -> list[str]:
    """``admin_shell_run()`` wrapped into lines of at most 76 columns at indent 0 (D25, H15): a
    terminal never wraps them, so what is pasted is what it shows."""
    return wrap_command(admin_shell_run(form, config, env, script), indent=0)


def rebuild_after_stream_replaced() -> str:
    """The host's commands after the CDC or Kinesis stream was replaced (runbook, CDC stream
    FAILED), written one way wherever they are printed: accept the new stream and read all it
    holds, start replication, then make every table equal to DSQL while it runs (changes between the
    old stream and the new one were never delivered). Each asks in a terminal (S4)."""
    return joined(rebuild_after_stream_replaced_commands())
