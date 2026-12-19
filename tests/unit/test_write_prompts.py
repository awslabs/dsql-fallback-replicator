# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Every write command shows what it changes and asks (design §3.8, S3-S5): each write leaf of the
registry, and each write form of a conditional one, runs through ``main.main`` with the recording
fakes of ``readonly_fakes`` in four ways:

1. a terminal, Enter at the question: the preview, ``Type <word> to …: `` (or ``Type <word> once …``),
   ``cancelled: nothing changed (got an empty line, not <word>)``, exit 0, and nothing written;
2. a terminal, the word typed: the write the case names happens;
3. no terminal and no ``--yes``: ``dry run: nothing changed``, the command with its flag in ``next:``
   (marked confirmed), exit ``Leaf.previewed_exit``, and nothing written;
4. ``--yes`` and no terminal: the write happens and nothing is asked.

"Written" is anything a command changed: a statement that is no read, a file under the host's
directories (the activity log aside), a process that is not a read (systemctl's verbs, a child of
dfr start), or what a fake child of start, stop and teardown was asked to do.

The exceptions of §3.8 carry their own cases: config set-password (the password typed twice is the
confirmation, never from a pipe), configure (its answers alone: no final question since the
2026-12-18 redesign), teardown (D38's word), start after a failed sample (``force``), run (the
machine's without a terminal), rollback (D36's words) and the rollback dry run (S44): it asks
nothing, records one ``dry_run`` row of ``cutback_log`` and its commit and writes nothing else; on
a frozen target not even that; ``dfr rollback`` declined in a terminal writes nothing, not even the
row. ``shell --write`` asks nothing (G12): in a terminal it runs at once after one line, and without
one it needs ``--yes`` (exit 2); test_shell has those cases.
"""

from __future__ import annotations

import contextlib
import os
import re
import subprocess
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import readonly
from dsql_fallback_replicator.cli import main as cli_main, surface
from dsql_fallback_replicator.cli.output import plain

from .runnable_checks import rendered_problems
from .readonly_fakes import (
    NOW,
    PASSWORD_ENV,
    SHARD,
    Piped,
    Ran,
    Terminal,
    World,
    first_words,
    host_files,
    make_world,
    reads,
    run_main,
    watchdog,
)

pytestmark = pytest.mark.filterwarnings("ignore::getpass.GetPassWarning")   # a fake terminal has no echo

PG, MYSQL = "aurora-postgresql", "aurora-mysql"
MODES = ("enter", "word", "preview", "yes")


# --------------------------------------------------------------------------- what was written


_files = host_files


_READ_PROGRAMS = {"git"}           # main's build lookup


def _process_writes(world: World) -> list[list[str]]:
    found = []
    for argv in world.recorder.written_processes:
        name = Path(argv[0]).name if argv else ""
        if name in _READ_PROGRAMS:
            continue
        if name == "systemctl" and len(argv) > 1 and argv[1] in readonly.SYSTEMCTL_READS:
            continue
        if name in ("mysql", "mariadb") and argv[1:] == ["--version"]:
            continue
        found.append(argv)
    return found


@dataclass
class Probe:
    """A fake child runner's record (dfr start's, stop's and teardown's): what it was asked."""

    calls: list[list[str]] = field(default_factory=list)

    def writes(self) -> list[list[str]]:
        return [argv for argv in self.calls if not _read_call(argv)]


def _read_call(argv: list[str]) -> bool:
    if argv[:1] == ["systemctl"]:
        return len(argv) > 1 and argv[1] in readonly.SYSTEMCTL_READS
    words = _child_words(argv)
    return words[:2] in (["run", "--check"], ["check", "--json"], ["run", "--dry-run"], ["status", "--json"],
                         ["rollback", "--json"]) or "teardown_cmd" in " ".join(argv)


def _child_words(argv: list[str]) -> list[str]:
    for i, word in enumerate(argv):
        if word.endswith("config.yaml"):
            return argv[i + 1:]
    return argv


@dataclass
class Footprint:
    """What a command changed."""

    statements: list[tuple[str, str]]
    files: list[str]
    processes: list[list[str]]
    children: list[list[str]]
    clients: list[list[str]]

    @property
    def nothing(self) -> bool:
        return not (self.statements or self.files or self.processes or self.children or self.clients)


def footprint(world: World, before: dict[str, bytes], probe: Optional[Probe]) -> Footprint:
    from dsql_fallback_replicator.meta.operation import KEY_PREFIX

    # The row of a command in progress is a record its end takes away (``Recorder.writes`` leaves
    # it out): none may be left once the command has ended, however it ended.
    left = [row for row in world.target.tables.get("_dfr_meta.status_cache", [])
            if str(row.get("cache_key", "")).startswith(KEY_PREFIX)]
    assert left == [], left
    after = _files(world.root)
    files = sorted(k for k in set(before) | set(after) if before.get(k) != after.get(k))
    return Footprint(statements=world.recorder.writes(), files=files, processes=_process_writes(world),
                     children=probe.writes() if probe is not None else [],
                     clients=[argv for argv, _ in world.recorder.clients])


# --------------------------------------------------------------------------- the worlds the cases need


def _dlq(world: World) -> None:
    from .cdc_records import change

    raw = change("app.orders", "u", {"id": 1, "note": "late"}, int(NOW.timestamp() * 1e9)).decode()
    world.target.insert("dlq", id=7, shard_id=SHARD, sequence_number="49650000000000000003", table_key="app.orders",
                        pk="1", ts_ns=int(NOW.timestamp() * 1e9), raw_json=raw, error_class="apply",
                        error_code="22001", error_message="value too long", attempts=3,
                        received_at=NOW - timedelta(minutes=5), status="pending")


def _ledger(world: World) -> None:
    world.target.insert("tx_ledger", tx_id="tx-0001", total_records=2, received_count=1, record_ids=["tx-0001-1"],
                        table_keys=["app.orders"], first_seen_at=NOW - timedelta(hours=1),
                        last_seen_at=NOW - timedelta(hours=1), first_arrival_at=NOW - timedelta(hours=1),
                        status="incomplete")


def _sentinel(world: World) -> None:
    from dsql_fallback_replicator.config import load_config
    from dsql_fallback_replicator.sentinel import Sentinel

    sentinel = Sentinel.for_config(load_config(str(world.config)), world.state_dir)
    for _ in range(100):
        if sentinel.record_fatal("the target refused the connection"):
            break
    assert sentinel.detail() is not None


def _service(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """The world's configuration is the service's (the unit runs only that one, S32), and the
    caller is root (the wrapper's)."""
    from dsql_fallback_replicator.cli import service_cmd

    monkeypatch.setattr(service_cmd, "HOST_CONFIG", os.path.abspath(world.config))


def _kwdefault(monkeypatch: pytest.MonkeyPatch, function: Any, **values: Any) -> None:
    for name, value in values.items():
        monkeypatch.setitem(function.__kwdefaults__, name, value)


class StartChildren(Probe):
    """dfr start's children (as dfr) and systemctl, canned: a prepared target, not started;
    ``first``: a target not prepared yet (the first start, whose init asks)."""

    def __init__(self, world: World, *, sample_fails: bool = False, first: bool = False) -> None:
        super().__init__()
        from . import test_start_flow as flow

        self.world = world
        self.flow = flow
        self.sample_fails = sample_fails
        self.first = first
        self.active = False

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        flow = self.flow
        if argv[0] == "systemctl":
            if argv[1] in ("enable", "start", "restart"):
                self.active = True
            return subprocess.CompletedProcess(argv, 0, "", "")
        words = _child_words(argv)
        if words[:2] == ["run", "--check"]:
            code, out = flow.run_check(0, started=False)
        elif words[:1] == ["check"] and self.first:
            code, out = flow.full_check(1)          # the target is not prepared: init's changes, asked
        elif words[:1] == ["check"]:
            code, out = flow.full_check(0, checks=[], needs_init=False, would_change=[], migration=False)
        elif words[:1] == ["init"]:
            code, out = flow.init_result()
        elif words[:2] == ["run", "--dry-run"]:
            code, out = flow.sample(failed=3) if self.sample_fails else flow.sample()
        else:
            raise AssertionError(f"no such child of dfr start: {words}")
        return subprocess.CompletedProcess(argv, code, out, "")

    def unit(self) -> Any:
        flow = self.flow
        return flow.RUNNING if self.active else flow.NEVER


def _start(world: World, monkeypatch: pytest.MonkeyPatch, *, sample_fails: bool = False,
           first: bool = False) -> Probe:
    from dsql_fallback_replicator.cli import start_cmd

    _service(world, monkeypatch)
    children = StartChildren(world, sample_fails=sample_fails, first=first)
    _kwdefault(monkeypatch, start_cmd.run_start, runner=children, read_unit=children.unit, euid=lambda: 0,
               wait_seconds=0.0, sleep=lambda seconds: None)
    monkeypatch.setattr(start_cmd, "_changed_files", lambda config, env, since: [])
    return children


def _stop(world: World, monkeypatch: pytest.MonkeyPatch) -> Probe:
    from dsql_fallback_replicator import systemd
    from dsql_fallback_replicator.cli import service_cmd

    from .readonly_fakes import unit_text

    _service(world, monkeypatch)
    probe = Probe()
    state = {"active": True}

    def runner(argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        probe.calls.append(list(argv))
        if argv[:2] in (["systemctl", "stop"], ["systemctl", "disable"]):
            state["active"] = False
        return subprocess.CompletedProcess(argv, 0, "", "")

    def unit() -> Any:
        return systemd.parse_show((unit_text("active", "running", pid="4242") if state["active"] else
                                   unit_text("inactive", "dead")).replace("\\n", "\n"))

    _kwdefault(monkeypatch, service_cmd.run_stop, runner=runner, read_unit=unit, euid=lambda: 0, wait_seconds=0.0,
               sleep=lambda seconds: None)
    return probe


def _teardown(world: World, monkeypatch: pytest.MonkeyPatch) -> Probe:
    from dsql_fallback_replicator.cli import teardown_cmd

    from . import test_teardown

    host = test_teardown.Host()
    probe = Probe()

    def runner(argv: list[str], **kwargs: Any) -> Any:
        probe.calls.append(list(argv))
        kwargs.setdefault("stdin", subprocess.DEVNULL)
        return host(argv, **kwargs)

    _kwdefault(monkeypatch, teardown_cmd.run_teardown, runner=runner, read_unit=host.unit, euid=lambda: 0)
    return probe


class _Stdin:
    """``sys.stdin`` as it is when used: a default argument bound at import (``run_configure``'s)
    would keep the test process's own."""

    def __getattr__(self, name: str) -> Any:
        import sys

        return getattr(sys.stdin, name)


def _configure(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator.cli import configure_cmd

    monkeypatch.setattr(configure_cmd, "_is_root", lambda: True)
    _kwdefault(monkeypatch, configure_cmd.run_configure, stdin=_Stdin())


def _password(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    import getpass

    def typed(prompt: str = "Password: ", stream: Any = None) -> str:
        line = __import__("sys").stdin.readline()
        return line.rstrip("\n")

    monkeypatch.setattr(getpass, "getpass", typed)


def _foreground_run(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr run in a terminal, stopped a moment after it starts (as Ctrl-C would)."""
    from dsql_fallback_replicator.cli import run_cmd

    @contextlib.contextmanager
    def stop_soon(stop: threading.Event) -> Iterator[None]:
        timer = threading.Timer(1.5, stop.set)
        timer.daemon = True
        timer.start()
        try:
            yield
        finally:
            timer.cancel()

    monkeypatch.setattr(run_cmd, "stop_on_signals", stop_soon)


# --------------------------------------------------------------------------- the cases


Setup = Callable[[World, pytest.MonkeyPatch], Optional[Probe]]


@dataclass(frozen=True)
class WriteCase:
    argv: tuple[str, ...]
    state: str = "prepared"
    engine: str = PG
    word: Optional[str] = None              # None: the leaf's
    before: str = ""                        # what is typed before the word (configure's answers)
    setup: Optional[Setup] = None
    modes: tuple[str, ...] = MODES
    yes: tuple[str, ...] = ("--yes",)
    yes_at: Optional[int] = None            # where --yes goes (None: at the end)
    # The write the case names: a part of a statement, a file, a process or a child's words.
    wrote: Optional[str] = None
    previewed_exit: Optional[int] = None    # None: the leaf's
    label: str = ""

    @property
    def id(self) -> str:
        return " ".join(self.argv) + f" [{self.state}{', ' + self.label if self.label else ''}]"


def _with(*setups: Callable[..., Any]) -> Setup:
    """The steps in turn, each given the world and, when it takes one, the monkeypatch."""
    import inspect

    def setup(world: World, monkeypatch: pytest.MonkeyPatch) -> Optional[Probe]:
        probe = None
        for step in setups:
            takes = len(inspect.signature(step).parameters)
            found = step(world, monkeypatch) if takes >= 2 else step(world)
            probe = found if isinstance(found, Probe) else probe
        return probe
    return setup


# configure's answers for a first install (test_configure_install's MYSQL_SECRET): engine, region,
# account, cluster, stream, the choice (1), original, clone, password source, secret, schemas, SNS topic.
CONFIGURE_ANSWERS = ("aurora-mysql\n\n\nexampleclusterid0123456789\n\n\n"
                     "app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com\n\n1\n"
                     "arn:aws:secretsmanager:us-east-1:111122223333:secret:rds!cluster-1a2b-AbC123\napp\n\n")

WRITE_CASES: tuple[WriteCase, ...] = (
    # configure asks no final question (decision 2 of the 2026-12-18 redesign): its answers write
    # the file, and the word typed after them is never read (no "enter" case to decline).
    WriteCase(("configure",), state="unconfigured", before=CONFIGURE_ANSWERS, setup=_with(_configure),
              modes=("word",), wrote="etc/config.yaml"),
    WriteCase(("config", "set", "observability.log_level=DEBUG"), wrote="etc/config.d/90-local.yaml"),
    WriteCase(("config", "set-password", PASSWORD_ENV), setup=_with(_password), modes=("enter", "word", "preview"),
              word="s3cret\ns3cret", wrote="etc/dfr.env"),
    WriteCase(("init", "--confirm-migration-complete"), state="not_prepared", wrote="CREATE SCHEMA"),
    WriteCase(("init", "--confirm-migration-complete"), state="not_prepared", engine=MYSQL, wrote="CREATE",
              label="MySQL"),
    # The 2026-12-18 redesign (G06): only the first start asks, for init's changes; a start on a
    # prepared target just runs, and a failed sample refuses (--force accepts it, on purpose).
    WriteCase(("start",), state="not_prepared", setup=_with(lambda w, m: _start(w, m, first=True)),
              yes=("--yes", "--confirm-migration-complete"), wrote="systemctl enable"),
    WriteCase(("start",), setup=_with(_start), modes=("yes",), wrote="systemctl enable", label="a later start"),
    WriteCase(("start", "--force"), setup=_with(lambda w, m: _start(w, m, sample_fails=True)), modes=("yes",),
              wrote="systemctl enable", label="a failed sample"),
    WriteCase(("stop",), state="running", setup=_with(_stop), wrote="systemctl stop"),
    WriteCase(("stop", "--disable"), state="running", setup=_with(_stop), wrote="systemctl disable"),
    # verify asks nothing (G08, decision 2; without a terminal it runs too): --yes changes nothing,
    # test_verify_compares_without_a_question runs it without.
    WriteCase(("verify", "--tables", "app.orders"), state="running", modes=("yes",), wrote="verify_log"),
    # The world's configuration is the service's (S32): another file's host part never drives the unit.
    WriteCase(("teardown",), state="frozen", setup=_with(_service, _teardown), wrote="systemctl disable"),
    WriteCase(("admin", "resync", "--tables", "app.orders"), wrote="snapshot_progress"),
    WriteCase(("admin", "checkpoint", "reset", "--all", "--to", "oldest"), wrote="checkpoint"),
    WriteCase(("admin", "checkpoint", "replay", "--shard", SHARD, "--from", "1", "--to", "49650000000000000009"),
              state="running", wrote="watermark"),
    WriteCase(("admin", "mapping", "refresh"), wrote="catalog_cache"),
    WriteCase(("admin", "dlq", "replay", "--all"), state="running", setup=_with(_dlq), wrote="dlq"),
    WriteCase(("admin", "dlq", "purge", "--all"), state="running", setup=_with(_dlq), wrote="dlq"),
    WriteCase(("admin", "state", "unfreeze", "--reason", "back to DSQL"), state="frozen", wrote="lease",
              yes=("--yes",)),
    WriteCase(("admin", "state", "reset"), state="frozen", wrote="TRUNCATE"),
    WriteCase(("admin", "state", "drop"), wrote="DROP"),
    WriteCase(("admin", "transactions", "ack", "--all"), state="running", setup=_with(_ledger), wrote="tx_ledger"),
    WriteCase(("run", "--reset-crash-limit"), setup=_with(_sentinel), wrote=".sentinel"),
    # run in a terminal outside systemd (S37); without one it is systemd's (the machine's).
    WriteCase(("run",), setup=_with(_foreground_run), modes=("enter", "word"), wrote="lease"),
)

# What these tests found in other groups' files (O3: each goes to the file's owner as a fix step; the
# tests stay as written). Keyed by the case's command and the mode.
FINDINGS: dict[tuple[tuple[str, ...], str], str] = {}

# An old form whose preview names the command that replaces it (§2.4, S30): dfr start clears the
# restart stop itself, so run --reset-crash-limit's preview points there, not at its own --yes form.
ALIAS_PREVIEWS: dict[tuple[str, ...], str] = {("run", "--reset-crash-limit"): "dfr start"}


def _param(case: WriteCase, mode: str) -> Any:
    finding = FINDINGS.get((case.argv, mode))
    marks = [pytest.mark.xfail(strict=True, reason=finding)] if finding else []
    return pytest.param(case, mode, id=f"{case.id} | {mode}", marks=marks)


RUNS = [_param(case, mode) for case in WRITE_CASES for mode in case.modes]


@pytest.fixture(autouse=True)
def _mode_off(request: pytest.FixtureRequest) -> Iterator[None]:
    readonly.leave()
    try:
        yield from watchdog(request, 120)
    finally:
        readonly.leave()
        readonly.refusals.clear()


def _leaf(case: WriteCase) -> surface.Leaf:
    return surface.leaf_of(cli_main.parse_args(["/etc/dsql-fallback-replicator/config.yaml", *case.argv]))


def _word(case: WriteCase) -> str:
    word = case.word or _leaf(case).word
    assert word, case.id
    return word


def _matches(found: Footprint, wanted: str) -> bool:
    if wanted == "client":
        return bool(found.clients)
    texts = ([sql for _, sql in found.statements] + found.files + [" ".join(argv) for argv in found.processes]
             + [" ".join(argv) for argv in found.children])
    return any(wanted in text for text in texts)


def _run(case: WriteCase, mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
         ) -> tuple[World, Ran, Footprint]:
    world = make_world(case.state, case.engine, tmp_path / "host", monkeypatch)
    probe = case.setup(world, monkeypatch) if case.setup else None
    before = _files(world.root)
    if mode in ("enter", "word"):
        typed = case.before + (_word(case) + "\n" if mode == "word" else "\n")
        ran = run_main(world, case.argv, stdin=Terminal(typed), terminal=True)
    else:
        at = len(case.argv) if case.yes_at is None else case.yes_at
        argv = case.argv[:at] + (case.yes if mode == "yes" else ()) + case.argv[at:]
        ran = run_main(world, argv, stdin=Piped(""))
    return world, ran, footprint(world, before, probe)


def _context(ran: Ran, found: Footprint) -> str:
    return f"exit {ran.code}\nstdout:\n{ran.out[-3000:]}\nstderr:\n{ran.err[-2000:]}\nwritten: {found}"


@pytest.mark.parametrize(("case", "mode"), RUNS)
def test_a_write_command_shows_and_asks(case: WriteCase, mode: str, tmp_path: Path,
                                        monkeypatch: pytest.MonkeyPatch) -> None:
    leaf = _leaf(case)
    world, ran, found = _run(case, mode, tmp_path, monkeypatch)
    context = _context(ran, found)
    if mode in ("enter", "preview"):
        # Nothing was written, so the fakes answered every read: the command ends as it would. After
        # a write the fakes do not keep what was written, and a later read may not find it.
        assert "unexpected internal error" not in ran.err, context
    if mode == "enter":
        word = _word(case).split("\n")[0]
        if case.word and "\n" in case.word:              # the password twice: Enter is no password
            assert "nothing changed" in ran.out + ran.err, context
        else:
            # A terminal's screen: the word to type and the decline's lead are painted (the
            # 2026-12-09 visual style v2, P1); the words are read plain.
            # The first start's question puts its precondition first (G06: "Type yes once ...").
            assert f"Type {word} to " in plain(ran.out) or f"Type {word} once " in plain(ran.out), context
            # Every write command's Enter: prompt.say_cancelled's line (configure asks no final
            # question since the 2026-12-18 redesign, so it has no "enter" case).
            assert f"cancelled: nothing changed (got an empty line, not {word})" in plain(ran.out), context
        assert ran.code == 0, context
        assert found.nothing, context
    elif mode == "word":
        assert case.wrote is None or _matches(found, case.wrote), context
        assert not found.nothing, context
    elif mode == "preview":
        if leaf.path == ("config", "set-password"):
            assert ran.code == 2 and "terminal" in ran.err, context    # never from a pipe
        elif case.argv in ALIAS_PREVIEWS:
            assert "next:" in ran.out and ALIAS_PREVIEWS[case.argv] in ran.out.split("next:", 1)[1], context
        else:
            assert "dry run: nothing changed" in ran.out, context
            assert "next:" in ran.out and " --yes" in ran.out.split("next:", 1)[1], context
            assert ran.code == (case.previewed_exit if case.previewed_exit is not None else leaf.previewed_exit), \
                context
        assert found.nothing, context
    else:
        assert "Type " not in ran.out, context
        assert case.wrote is None or _matches(found, case.wrote), context
        assert not found.nothing, context


@pytest.mark.parametrize("mode", ["enter", "preview"])
def test_verify_compares_without_a_question(mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """G08: verify only compares and records each table's result, which needs no undoing: in a
    terminal (a newline pasted after it waits for the shell) and without one, it runs at once."""
    case = WriteCase(("verify", "--tables", "app.orders"), state="running", wrote="verify_log")
    world, ran, found = _run(case, mode, tmp_path, monkeypatch)
    context = _context(ran, found)
    assert "Type " not in plain(ran.out) and "dry run" not in ran.out, context
    assert "unexpected internal error" not in ran.err and _matches(found, "verify_log"), context


PIPED_CASES = [pytest.param(case, id=case.id) for case in WRITE_CASES
               if "preview" in case.modes and case.argv not in ALIAS_PREVIEWS and not (case.word and "\n" in case.word)]


@pytest.mark.parametrize("case", PIPED_CASES)
def test_a_pipe_on_a_terminal_s_output_says_why_and_names_the_command_that_asks(
        case: WriteCase, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Standard input a terminal, standard output not (``dfr stop | tee``): D35 keeps asking only
    when both are, so it previews, and the preview says why, then names the command without its
    flag (it asks) before the confirmed one, each in its own next: (the benchmark review of
    2026-12-09, rank 10). Exit 2, nothing written."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    leaf = _leaf(case)
    world = make_world(case.state, case.engine, tmp_path / "host", monkeypatch)
    probe = case.setup(world, monkeypatch) if case.setup else None
    before = _files(world.root)
    ran = run_main(world, case.argv, stdin=Terminal(""), terminal=False)
    found = footprint(world, before, probe)
    context = _context(ran, found)
    assert found.nothing and ran.code == leaf.previewed_exit == 2, context
    text = plain(ran.out)
    # A title may come first (a configuration's other than the service's). The 2026-12-18
    # skeleton: one next:, the command that asks; the confirmed form is --verbose's.
    assert "dry run: nothing changed (stdout is a pipe, not a terminal)\n" in text, context
    asked = text.split("\nnext: [host] run it without the pipe to be asked:\n", 1)[1]
    assert "--yes" not in asked and asked.strip() and "next:" not in asked, context
    assert text.count("next:") == 1, context
    assert "Type " not in text, context
    assert rendered_problems(ran.out, strict_width=True, tolerate=()) == [], context


def test_every_write_leaf_has_a_case() -> None:
    covered = {_leaf(case).path for case in WRITE_CASES}
    # rollback asks its own words (D36) and its dry run asks nothing (S44): the tests below.
    assert callable(test_the_dry_run_asks_nothing_and_records_one_row)
    covered.add(("rollback",))
    for leaf in surface.LEAVES:
        if leaf.cls == "write":
            assert leaf.path in covered, f"{leaf.name} has no case"
    # The write forms of the conditional leaves (S1): run in a terminal and run --reset-crash-limit;
    # rollback has its own cases below. shell --write asks nothing (G12): test_shell's cases.
    assert {("run",)} <= covered


def test_every_case_is_a_write_as_parsed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    for case in WRITE_CASES:
        args = cli_main.parse_args(["/etc/dsql-fallback-replicator/config.yaml", *case.argv])
        assert surface.classify(args, interactive=True) == "write", case.id


# --------------------------------------------------------------------------- the rollback and its dry run


def _dry_run_rows(found: Footprint) -> list[str]:
    return [sql for _, sql in found.statements if "cutback_log" in sql and first_words(sql).startswith("INSERT")]


def _rollback(argv: tuple[str, ...], state: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *,
              terminal: bool, typed: str = "", engine: str = PG) -> tuple[World, Ran, Footprint]:
    world = make_world(state, engine, tmp_path / "host", monkeypatch)
    before = _files(world.root)
    ran = run_main(world, argv, stdin=Terminal(typed) if terminal else Piped(typed), terminal=terminal)
    return world, ran, footprint(world, before, None)


@pytest.mark.parametrize("engine", [PG, MYSQL])
@pytest.mark.parametrize(("argv", "terminal"), [
    (("rollback", "--dry-run"), False), (("rollback", "--dry-run"), True), (("rollback",), False),
    (("rollback", "--json"), True)], ids=["dry-run", "dry-run in a terminal", "no terminal", "json in a terminal"])
def test_the_dry_run_asks_nothing_and_records_one_row(argv: tuple[str, ...], terminal: bool, engine: str,
                                                      tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, ran, found = _rollback(argv, "running", tmp_path, monkeypatch, terminal=terminal, engine=engine)
    context = _context(ran, found)
    assert "Type " not in ran.out, context
    rows = _dry_run_rows(found)
    assert len(rows) == 1, context
    assert [sql for _, sql in found.statements] == rows, context          # nothing else written
    assert found.files == [] and found.processes == [] and found.clients == [], context
    assert _kind_of(world, rows[0]) == "dry_run", context
    # Its commit, on the connection that sent it, and no other.
    where = next(where for where, sql in found.statements if sql == rows[0])
    assert world.recorder.commits == [where], context
    assert world.recorder.refusals == [], context


def _kind_of(world: World, insert: str) -> Optional[str]:
    """The kind a cutback_log INSERT records: its first value (PostgreSQL's parameter, MySQL's literal)."""
    import re

    for (_, sql), values in zip(world.recorder.statements, world.recorder.values):
        if sql == insert:
            if values:
                return str(values[0])
            found = re.search(r"VALUES \('([^']*)'", sql)
            return found.group(1) if found else None
    return None


@pytest.mark.parametrize("argv", [("rollback", "--dry-run"), ("rollback",)])
def test_on_a_frozen_target_the_dry_run_records_nothing(argv: tuple[str, ...], tmp_path: Path,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    world, ran, found = _rollback(argv, "frozen", tmp_path, monkeypatch, terminal=False)
    assert found.nothing, _context(ran, found)


@pytest.mark.parametrize("state", ["prepared", "running", "cutback_unfinished"])
def test_rollback_under_a_pipe_is_the_dry_run_and_says_why(state: str, tmp_path: Path,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr rollback | tee`` at a terminal: still the dry run (D35, D36), recorded as any (S44), but
    it says why: in "nothing to do now"'s place, with dfr rollback to run without the pipe; on an
    unfinished rollback, how to finish it (the benchmark review of 2026-12-09, rank 10). After a
    failed check, next: is its step and no line offers force: force is typed at the real rollback
    (G10-01, decision 3). Never "in a terminal", to someone at one."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    world = make_world(state, PG, tmp_path / "host", monkeypatch)
    before = _files(world.root)
    ran = run_main(world, ("rollback",), stdin=Terminal(""), terminal=False)
    found = footprint(world, before, None)
    context = _context(ran, found)
    text = " ".join(plain(ran.out).split())
    assert "Type " not in text and "nothing to do now" not in text and "in a terminal" not in text, context
    if state == "cutback_unfinished":
        assert found.nothing, context
        assert text.endswith("next: [host] finish it without the pipe: dfr rollback"), context
    elif "a rollback would go ahead" in text:
        assert len(_dry_run_rows(found)) == 1, context
        assert text.endswith("next: [host] only on a rollback day, run it without the pipe: dfr rollback"), context
    else:
        assert len(_dry_run_rows(found)) == 1 and text.startswith("dry run: a rollback now would be refused ("), \
            context
        # The pipe never reads as the way to accept them (the review of the safety batch, W4).
        assert "--force" not in text and "accept" not in text and "(a pipe?)" not in text, context
    assert rendered_problems(ran.out, strict_width=True, tolerate=()) == [], context


def test_rollback_declined_in_a_terminal_writes_nothing_not_even_a_dry_run_row(tmp_path: Path,
                                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    world, ran, found = _rollback(("rollback",), "running", tmp_path, monkeypatch, terminal=True,
                                  typed="DSQL incident\n\n")
    context = _context(ran, found)
    assert "Type force " in plain(ran.out), context
    assert "cancelled: nothing changed (got an empty line, not force)" in plain(ran.out), context
    assert found.nothing and _dry_run_rows(found) == [], context


def test_rollback_apply_is_its_own_confirmation_and_freezes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, ran, found = _rollback(("rollback", "--apply", "--reason", "incident 7", "--force"), "running", tmp_path,
                                  monkeypatch, terminal=False)
    context = _context(ran, found)
    assert ran.code == 0 and "Type " not in ran.out, context
    assert any("lease" in sql and "frozen_at" in sql for _, sql in found.statements), context


def test_rollback_verify_compares_without_asking_then_asks_the_rollback_s_questions(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision 2 (S38's question removed): in a terminal, rollback --verify compares at once (it
    records only each table's result), then the preview and the reason; a cancel there freezes
    nothing and records no rollback row."""
    world, ran, found = _rollback(("rollback", "--verify"), "running", tmp_path, monkeypatch, terminal=True,
                                  typed="\n\n")
    context = _context(ran, found)
    assert "Type verify" not in plain(ran.out), context
    assert "cancelled: nothing changed (got an empty line, not a reason)" in plain(ran.out), context
    assert ran.code == 1 and _dry_run_rows(found) == [], context
    assert not any("lease" in sql and "frozen_at" in sql for _, sql in found.statements), context


def test_the_fixtures_see_a_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The footprint is not blind: a file written and a statement sent show."""
    world = make_world("prepared", PG, tmp_path / "host", monkeypatch)
    before = _files(world.root)
    (world.state_dir / "x").write_text("x")
    world.recorder.statements.append(("target", "DELETE FROM _dfr_meta.dlq"))
    found = footprint(world, before, None)
    assert found.files == ["state/x"] and not found.nothing and not reads("DELETE FROM x")
