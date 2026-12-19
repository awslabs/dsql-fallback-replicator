# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Read-only commands write nothing (design S2, §3.7): every read-only leaf of the registry, every
read-only form of a conditional one and every old name of one runs through ``main.main`` in nine
states of the host, both target engines, with the production code down to the drivers
(``readonly_fakes``). For each run:

- the guard refused nothing (a tripped guard is a bug too);
- no connection committed, and every statement the tool sent starts with a read
  (``readonly_fakes.TOOL_READ_STARTS``: the tool's own statements, judged by their first keyword);
- every AWS operation that reached the endpoint is a read (``readonly.AWS_READS``);
- the only processes started in the mode are ``systemctl show|is-enabled|is-active``, the MySQL
  driver's ``lsb_release -a`` and, for a shell, its client and the mysql client's ``--version`` probe;
- the activity log grew by the command's one record line (``logs --activity``: none, S36), and
  after it only the screen it kept (``    | `` lines; a view's, none: ``activity.keeps_output``).

The shells are checked by how the client is started, never by what it does (U2): its argv and
environment. The thread case: a read-only handler's threads and executor workers are refused too.
"""

from __future__ import annotations

import io
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from dsql_fallback_replicator import activity, readonly
from dsql_fallback_replicator.cli import commands, main as cli_main, prompt, shell_cmd, surface

from .readonly_fakes import (
    STATES,
    Case,
    World,
    config_text,
    host_files,
    make_world,
    reads,
    run_main,
    stdin_for,
    watchdog,
)

PG, MYSQL = "aurora-postgresql", "aurora-mysql"
BOTH = (PG, MYSQL)
SELECT = "SELECT 1"


def _case(*argv: str, stdin: str | None = None, terminal: bool = False, engines: tuple[str, ...] = BOTH,
          alias: bool = False) -> Case:
    return Case(tuple(argv), stdin=stdin, terminal=terminal, engines=engines, alias=alias)


# §3.7's cases. The configuration given on standard input for config --file - is the world's own
# (CONFIG_STDIN: replaced by the test with its text).
CONFIG_STDIN = "<the world's configuration>"
READ_ONLY_CASES: tuple[Case, ...] = (
    _case(),
    _case("--verbose"),
    _case("--json"),
    _case("status"),
    _case("status", "--verbose"),
    _case("status", "--json"),
    _case("status", "--tables"),
    _case("status", "--tables", "--verbose"),
    _case("check"),
    _case("check", "--verbose"),
    _case("check", "--json"),
    _case("check", "--accept-row-count-mismatch"),
    _case("logs"),
    _case("logs", "--activity"),
    _case("config"),
    _case("config", "--verbose"),
    _case("config", "target.host"),
    _case("config", "--json"),
    _case("config", "--file", "-", stdin=CONFIG_STDIN),
    _case("shell", "target", "-c", SELECT),
    _case("shell", "target", terminal=True),
    _case("shell", "target", stdin=f"{SELECT};\n"),
    # DSQL's shell reads the freeze from the target (H32): both engines.
    _case("shell", "dsql", "-c", SELECT),
    _case("shell", "dsql", stdin=f"{SELECT};\n"),
    _case("shell", "dsql", terminal=True),
    _case("admin", "dlq"),
    _case("admin", "transactions"),
    _case("admin", "checkpoint"),
    _case("admin", "mapping", "export"),
    _case("setup"),
    _case("setup", "prepare"),
    _case("setup", "clone"),
    _case("setup", "sql"),
    _case("setup", "ddl"),
    _case("setup", "stream"),
    _case("setup", "teardown"),
    # The admin shell's IAM policy (batch D, D26): printed, never applied.
    _case("setup", "admin-policy"),
    # The admin shell's requests since tools 5 (benchmark rank 15): packed, and the tools-only
    # block's machine word (no notice, so no alias case).
    _case("setup", "--packed"),
    _case("setup", "clone", "--packed"),
    _case("setup", "tools", "--packed"),
    _case("run", "--check", "--json"),
    _case("run", "--check"),
    _case("run", "--dry-run", "--duration", "1s"),
    _case("verify", "--tables", "app.orders", "--pk", "1"),
    _case("configure", "--example"),
    # The old names of read-only commands (S7): they run as their new form, which is read-only.
    _case("tables", alias=True),
    _case("tables", "--all", alias=True),
    _case("tables", "--table", "app.orders", alias=True),
    _case("activity", alias=True),
    _case("activity", "--last", "5", alias=True),
    _case("config", "check", alias=True),
    _case("config", "check", "-", stdin=CONFIG_STDIN, alias=True),
    _case("config", "show", alias=True),
    _case("config", "show", "target.host", "--changed", alias=True),
    _case("admin", "dlq", "list", alias=True),
    _case("admin", "checkpoint", "show", alias=True),
    _case("admin", "transactions", "show", alias=True),
    _case("setup", "aws", alias=True),
)

RUNS = [pytest.param(case, state, engine, id=f"{case.id} | {engine.split('-')[1]} | {state}")
        for case in READ_ONLY_CASES for engine in case.engines for state in STATES]


@pytest.fixture(autouse=True)
def _mode_off(request: pytest.FixtureRequest) -> Iterator[None]:
    readonly.leave()
    try:
        yield from watchdog(request, 120)
    finally:
        readonly.leave()
        readonly.refusals.clear()


def _world(state: str, engine: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> World:
    return make_world(state, engine, tmp_path / "host", monkeypatch)


def _stdin(case: Case, world: World) -> io.StringIO:
    if case.stdin == CONFIG_STDIN:
        text = world.config.read_text() if world.config.exists() else config_text(world.engine,
                                                                                  activity_log=world.activity)
        return stdin_for(Case(case.argv, stdin=text, terminal=case.terminal))
    return stdin_for(case)


def _allowed_process(argv: list[str], case: Case) -> bool:
    name = Path(argv[0]).name if argv else ""
    if name == "systemctl":
        return len(argv) > 1 and argv[1] in readonly.SYSTEMCTL_READS
    if name == "lsb_release":
        return tuple(argv) == readonly.DRIVER_PROBE
    if name in readonly.SHELL_CLIENTS:
        return case.argv[:1] == ("shell",)
    return False


def _aws_read(service: str, operation: str) -> bool:
    return bool(readonly.AWS_READS.match(operation)) or (service, operation) in readonly.AWS_CREDENTIALS


def assert_wrote_nothing(world: World, case: Case, ran: Any, before: dict[str, bytes] | None = None) -> None:
    """``before``: the host's files before the run (``host_files``), compared without the hook."""
    recorder = world.recorder
    context = f"exit {ran.code}\nstdout:\n{ran.out[-2000:]}\nstderr:\n{ran.err[-2000:]}"
    assert recorder.refusals == [], f"the guard refused something\n{context}"
    if before is not None:
        after = host_files(world.root)
        changed = sorted(k for k in set(before) | set(after) if before.get(k) != after.get(k))
        assert changed == [], f"a read-only command changed files on the host\n{context}"
    assert recorder.commits == [], f"a read-only command committed\n{context}"
    # §3.3: every connection the command opened is read-only at the server (the target's session
    # setting, or each transaction BEGIN READ ONLY), before any statement of its own is judged.
    opened = [(c.label, c.read_only_session) for c in recorder.connections]
    assert all(read_only for _, read_only in opened), f"a connection is not read-only: {opened}\n{context}"
    writes = [(where, sql) for where, sql in recorder.statements if not reads(sql)]
    assert writes == [], f"a read-only command sent a statement that is no read\n{context}"
    assert [op for op in recorder.aws if not _aws_read(*op)] == [], context
    assert [argv for argv in recorder.processes if not _allowed_process(argv, case)] == [], context
    assert "unexpected internal error" not in ran.err, context
    lines = world.activity_lines()
    if case.argv[:2] == ("logs", "--activity") or case.argv[:1] == ("activity",):
        assert lines == [], "reading the activity log grew it (S36)"
    elif world.state != "unconfigured":
        # One record line. Since the 2026-12-18 redesign every command but the views keeps its
        # full rendering after it, each line "    | " (activity.keeps_output); a view only its line.
        records = [line for line in lines if not line.startswith(activity.OUTPUT_PREFIX)]
        assert len(records) == 1, f"the activity log: {lines}\n{context}"
        if case.argv[:1] in _VIEWS:
            assert lines == records, f"a view kept its screen: {lines}\n{context}"


# The views' words (activity.VIEWS, with the old name tables: status --tables): their record is the
# one line.
_VIEWS = (*activity.VIEWS, ("tables",))


@pytest.mark.parametrize(("case", "state", "engine"), RUNS)
def test_a_read_only_command_writes_nothing(case: Case, state: str, engine: str, tmp_path: Path,
                                            monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world(state, engine, tmp_path, monkeypatch)
    before = host_files(world.root)
    ran = run_main(world, case.argv, stdin=_stdin(case, world), terminal=case.terminal)
    assert_wrote_nothing(world, case, ran, before)
    if case.alias:
        assert ran.err.startswith("note: dfr "), ran.err


# --------------------------------------------------------------------------- the cases cover the registry


def _parsed(case: Case) -> Any:
    return cli_main.parse_args(["/etc/dsql-fallback-replicator/config.yaml", *case.argv])


def test_every_case_is_read_only_as_parsed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    for case in READ_ONLY_CASES:
        assert surface.classify(_parsed(case), interactive=case.terminal) == "read-only", case.id


def test_the_cases_cover_every_read_only_leaf_and_every_alias_of_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    covered = {surface.leaf_of(_parsed(case)).path for case in READ_ONLY_CASES}
    read_only = {leaf.path for leaf in surface.LEAVES if leaf.cls == "read-only"}
    assert read_only - covered == set(), "a read-only leaf has no case"
    # The conditional leaves' read-only forms (S1): verify --pk, configure --example, run --check
    # and --dry-run.
    forms = {(surface.leaf_of(_parsed(case)).path, word) for case in READ_ONLY_CASES for word in case.argv}
    for path, word in ((("verify",), "--pk"), (("configure",), "--example"), (("run",), "--check"),
                       (("run",), "--dry-run")):
        assert (path, word) in forms, (path, word)
    # An old name's case says its notice (case.alias); a machine's word (no notice) has a plain one.
    typed = {case.argv[:len(alias.old)] for case in READ_ONLY_CASES for alias in surface.ALIASES}
    for alias in surface.ALIASES:
        if surface.find(alias.new).cls != "read-only" or alias.old == alias.new:
            continue
        assert alias.old in typed, f"the old name {' '.join(alias.old)} has no case"
    assert all(case.alias == bool(_parsed(case).notice) for case in READ_ONLY_CASES)


def test_every_state_is_run() -> None:
    assert {state for _, state, _ in (run.values for run in RUNS)} == set(STATES)
    assert len(STATES) == 9


# --------------------------------------------------------------------------- the shells (U2)


def _clients(world: World) -> list[tuple[list[str], dict[str, str]]]:
    return world.recorder.clients


def _one_client(world: World, ran: Any) -> tuple[list[str], dict[str, str]]:
    clients = _clients(world)
    assert len(clients) == 1, f"{clients}\n{ran.err}"
    return clients[0]


def _contains(argv: list[str], words: list[str]) -> bool:
    return any(argv[i:i + len(words)] == words for i in range(len(argv) - len(words) + 1))


INIT_COMMAND = "--init-command=SET SESSION TRANSACTION READ ONLY"
PG_READ_ONLY = "-c default_transaction_read_only=on"


@pytest.mark.parametrize("how", ["-c", "terminal", "stdin"])
def test_the_postgresql_target_shell_is_psql_with_a_read_only_session(how: str, tmp_path: Path,
                                                                      monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", PG, tmp_path, monkeypatch)
    argv = ("shell", "target", "-c", SELECT) if how == "-c" else ("shell", "target")
    ran = run_main(world, argv, stdin=stdin_for(Case(argv, stdin=f"{SELECT};\n" if how == "stdin" else None,
                                                     terminal=how == "terminal")), terminal=how == "terminal")
    client, env = _one_client(world, ran)
    assert client[:2] == ["psql", "-X"]
    assert PG_READ_ONLY in env.get("PGOPTIONS", ""), env.get("PGOPTIONS")
    assert ran.err == ""                        # read-only: no line of dfr's before the client (G12-03, G12-10)
    assert_wrote_nothing(world, Case(argv), ran)


@pytest.mark.parametrize("how", ["-c", "terminal", "stdin"])
def test_the_mysql_target_shell_has_one_read_only_init_command(how: str, tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", MYSQL, tmp_path, monkeypatch)
    argv = ("shell", "target", "-c", SELECT) if how == "-c" else ("shell", "target")
    ran = run_main(world, argv, stdin=stdin_for(Case(argv, stdin=f"{SELECT};\n" if how == "stdin" else None,
                                                     terminal=how == "terminal")), terminal=how == "terminal")
    client, _ = _one_client(world, ran)
    assert client[0] in ("mysql", "mariadb")
    assert client.count(INIT_COMMAND) == 1
    assert [word for word in client if word.startswith("--init-command")] == [INIT_COMMAND]
    assert ran.err == ""                        # read-only: no line of dfr's before the client (G12-03, G12-10)
    assert_wrote_nothing(world, Case(argv), ran)


@pytest.mark.parametrize(("given", "terminal"), [
    (("-c", SELECT), False), (("-c", SELECT), True), (("-f", "queries.sql"), False),
    (("-c", SELECT, "-c", "SELECT 2"), False)], ids=["-c", "-c in a terminal", "-f", "two -c"])
def test_dsql_shell_with_sql_runs_it_inside_begin_read_only(given: tuple[str, ...], terminal: bool, tmp_path: Path,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", PG, tmp_path, monkeypatch)
    ran = run_main(world, ("shell", "dsql", *given), terminal=terminal)
    client, _ = _one_client(world, ran)
    assert client[:2] == ["psql", "-X"]
    assert _contains(client, [*shell_cmd.DSQL_BEGIN, *given, *shell_cmd.DSQL_END])
    assert client[-1] == "ROLLBACK"
    assert ran.err == ""                        # guarded: no line of dfr's before the client (G12-01)
    assert_wrote_nothing(world, Case(("shell", "dsql")), ran)


def test_dsql_shell_with_standard_input_wraps_it_in_begin_read_only(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", PG, tmp_path, monkeypatch)
    ran = run_main(world, ("shell", "dsql"), stdin=stdin_for(Case((), stdin=f"{SELECT};\n")))
    client, _ = _one_client(world, ran)
    assert client[:2] == ["psql", "-X"]
    assert _contains(client, [*shell_cmd.DSQL_BEGIN, "-f", "-", *shell_cmd.DSQL_END])
    assert ran.err == ""
    assert_wrote_nothing(world, Case(("shell", "dsql")), ran)


def test_dsql_shell_in_a_terminal_is_not_guarded_and_says_so_first(tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", PG, tmp_path, monkeypatch)
    ran = run_main(world, ("shell", "dsql"), terminal=True)
    client, _ = _one_client(world, ran)
    assert "BEGIN READ ONLY" not in client and "ROLLBACK" not in client
    # S5, G12-11: said first, in one line that names the guarded inputs; no command, no --write.
    assert ran.err == "read-write on DSQL: a terminal session is not read-only (-c and -f are)\n"
    assert "dfr shell" not in ran.err and "--write" not in ran.err
    assert_wrote_nothing(world, Case(("shell", "dsql")), ran)


@pytest.mark.parametrize(("which", "engine"), [("target", PG), ("target", MYSQL), ("dsql", PG)])
def test_write_yes_opens_the_client_without_the_read_only_settings(which: str, engine: str, tmp_path: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", engine, tmp_path, monkeypatch)
    ran = run_main(world, ("shell", which, "--write", "--yes", "-c", SELECT))
    assert ran.code == 0, ran.err
    assert ran.err.startswith("read-write on ") and ran.err.count("\n") == 1, ran.err     # one line (G12-02)
    argv, env = _one_client(world, ran)
    if which == "dsql" or engine == PG:
        assert argv[:2] == ["psql", "-X"]              # no psqlrc in either mode (§3.6)
    assert "default_transaction_read_only" not in env.get("PGOPTIONS", "")
    assert not [word for word in argv if word.startswith("--init-command")]
    assert "BEGIN READ ONLY" not in argv


@pytest.mark.parametrize(("argv", "engine"), [
    (("shell", "target", "-c", SELECT, "--init-command=SET SESSION TRANSACTION READ WRITE"), MYSQL),
    (("shell", "target", "--init-command", "SET autocommit=1"), MYSQL),
    (("shell", "dsql", "-1", "-c", SELECT), PG),
    (("shell", "dsql", "--single-transaction", "-c", SELECT), PG),
])
def test_a_second_init_command_or_a_single_transaction_starts_no_client(argv: tuple[str, ...], engine: str,
                                                                        tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    world = _world("prepared", engine, tmp_path, monkeypatch)
    ran = run_main(world, argv)
    assert ran.code == 2, ran.err
    assert _clients(world) == []
    assert_wrote_nothing(world, Case(argv), ran)


# --------------------------------------------------------------------------- threads (S2)


def test_a_read_only_handlers_threads_and_workers_are_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch
                                                              ) -> None:
    """The mode is the process's: a file write and a writing connection from a thread and from an
    executor worker are refused, and recorded."""
    world = _world("prepared", PG, tmp_path, monkeypatch)
    victims = {"thread": tmp_path / "thread-wrote", "worker": tmp_path / "worker-wrote"}
    outcomes: dict[str, list[str]] = {"thread": [], "worker": []}

    def reach(where: str) -> None:
        from dsql_fallback_replicator.config import load_config
        from dsql_fallback_replicator.services import default_services

        try:
            victims[where].write_text("x")
            outcomes[where].append("file written")
        except PermissionError:
            outcomes[where].append("file refused")
        cfg = load_config(str(world.config))
        db = default_services(cfg).open_target(cfg)
        try:
            db.execute("INSERT INTO app.orders (id) VALUES (1)")
            outcomes[where].append("insert ran")
        except Exception as exc:  # noqa: BLE001 - the server's refusal
            outcomes[where].append(f"insert refused: {type(exc).__name__}")
            db.rollback()
        db.commit()
        db.close()

    def handler(args: Any) -> int:
        thread = threading.Thread(target=reach, args=("thread",))
        thread.start()
        thread.join(30)
        with ThreadPoolExecutor(1) as pool:
            pool.submit(reach, "worker").result(30)
        return 0

    monkeypatch.setattr(commands, "cmd_status", handler)
    ran = run_main(world, ("status",))
    assert ran.code == 0, ran.err
    for where in ("thread", "worker"):
        assert outcomes[where] == ["file refused", "insert refused: ReadOnlySqlTransaction"], outcomes
        assert not victims[where].exists()
    refused = world.recorder.refusals
    assert sum("thread-wrote" in r for r in refused) == 1 and sum("worker-wrote" in r for r in refused) == 1
    assert sum(r.startswith("a commit on") for r in refused) == 2, refused
    assert world.recorder.commits == []
    assert "is read-only and refused a write" in ran.err


@pytest.mark.parametrize("engine", BOTH)
def test_the_checks_see_a_write_a_commit_an_aws_write_and_a_process(engine: str, tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    """The recorder is not blind: a handler that tries each kind of write fails each check."""
    import subprocess

    import boto3

    world = _world("prepared", engine, tmp_path, monkeypatch)

    def handler(args: Any) -> int:
        from dsql_fallback_replicator.config import load_config
        from dsql_fallback_replicator.services import default_services

        cfg = load_config(str(world.config))
        db = default_services(cfg).open_target(cfg)
        with pytest.raises(Exception):
            db.execute("UPDATE _dfr_meta.lease SET owner_id = 'x' WHERE id = 1")
        db.rollback()
        db.commit()
        with pytest.raises(readonly.WriteRefused):
            boto3.session.Session(region_name="us-east-1").client("kinesis").put_record(
                StreamName="dfr-cdc", Data=b"x", PartitionKey="p")
        with pytest.raises(PermissionError):
            subprocess.run(["systemctl", "restart", "dsql-fallback-replicator"], check=False)
        return 0

    monkeypatch.setattr(commands, "cmd_status", handler)
    ran = run_main(world, ("status",))
    assert ran.code == 0, ran.err
    recorder = world.recorder
    assert recorder.connections and all(c.read_only_session for c in recorder.connections)
    assert [sql for _, sql in recorder.writes()] == ["UPDATE _dfr_meta.lease SET owner_id = 'x' WHERE id = 1"]
    assert [r.split(" at ")[0] for r in recorder.refusals] == [
        f"a commit on {readonly_target(world)}", "AWS kinesis PutRecord",
        "start systemctl restart dsql-fallback-replicator"]
    with pytest.raises(AssertionError):
        assert_wrote_nothing(world, Case(("status",)), ran)


def readonly_target(world: World) -> str:
    from .readonly_fakes import RUN_USER, TARGET_HOST

    port = 3306 if world.mysql else 5432
    return f"{TARGET_HOST}:{port}" + ("" if world.mysql else "/app") + f" as {RUN_USER}"


def test_the_fakes_refuse_around_themselves(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A connection that does not come through the recorded drivers never reaches a server."""
    import psycopg

    _world("prepared", PG, tmp_path, monkeypatch)
    with pytest.raises(AssertionError, match="around the recorded factories"):
        psycopg.Connection.connect("host=localhost")


def test_a_terminal_case_is_a_terminal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake terminal is one to the code that asks (prompt.interactive)."""
    world = _world("prepared", PG, tmp_path, monkeypatch)
    seen: list[bool] = []
    monkeypatch.setattr(commands, "cmd_status", lambda args: seen.append(prompt.interactive()) or 0)
    run_main(world, ("status",), terminal=True)
    run_main(world, ("status",))
    assert seen == [True, False]
