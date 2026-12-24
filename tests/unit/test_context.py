# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The rehearsal context (the benchmark review of 2026-12-09, other1; batch D, D10-D12, STYLE rule
39): ``dfr --config NAME`` is the wrapper's, which gives the program ``DFR_CONTEXT=NAME``. Under
it every screen prints a ``dfr …`` command as ``dfr --config NAME …`` (never one that runs the
service's file), except the words that read the host's and no configuration (``SERVICE_ONLY``).
One guard across the screen families: dfr alone, status (READY, DEGRADED, BROKEN), an error, a
bug, a usage error, the refused start, the setup host screens and the JSON. Without the context
(the program run with the file, an alias of before batch D) a rehearsal's status names no
command for --verbose."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Iterator

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import commands, output, status_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.service_cmd import refuse_other_config
from dsql_fallback_replicator.crash import Written, bug
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.runnable import (BINARY, HOST_CONFIG, SERVICE_ONLY, Command, asks, context_file,
                                               context_name, dfr, in_context, program_command, set_context, shown,
                                               without_context)

from . import test_next_step as alone
from . import test_status as status
from .runnable_checks import rendered_problems

NAME = "rehearsal"
HEAD = f"dfr --config {NAME}"


@pytest.fixture
def rehearsal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """The context ``rehearsal`` for ``tmp_path/rehearsal.yaml``: the directory of the context's
    files is the test's (``runnable.CONTEXT_DIR``), the context is reset after it."""
    folder = tmp_path.resolve()
    monkeypatch.setattr(runnable, "CONTEXT_DIR", str(folder))
    monkeypatch.setattr(runnable, "CONTEXT", None)
    assert set_context(NAME, str(folder / f"{NAME}.yaml")) == NAME
    yield folder / f"{NAME}.yaml"


# A command a screen prints: a copy block's line (indent 4 or more) or a More line's.
_PRINTED = re.compile(r"^(?: {4,}|More: (?:on this host, )?)(dfr(?: .*)?)$")


def printed(text: str) -> list[str]:
    return [m.group(1) for line in output.plain(text).splitlines() if (m := _PRINTED.match(line))]


def dfr_texts(value: Any) -> list[str]:
    """Every string of a JSON document that is a dfr command."""
    if isinstance(value, dict):
        return [text for item in value.values() for text in dfr_texts(item)]
    if isinstance(value, list):
        return [text for item in value for text in dfr_texts(item)]
    return [value] if isinstance(value, str) and (value == "dfr" or value.startswith("dfr ")) else []


def outside(commands: list[str]) -> list[str]:
    """The commands that do not name the context and are not of the host alone."""
    found = []
    for command in commands:
        words = command.split()
        if words[1:3] == ["--config", NAME] or (len(words) > 1 and words[1] in SERVICE_ONLY):
            continue
        found.append(command)
    return found


def context_problems(text: str) -> list[str]:
    """What on a screen under the context would run another file: a dfr command without it, the
    service's file or the program's own command line."""
    found = outside(printed(text))
    found += [f"names {leak}" for leak in (HOST_CONFIG, BINARY) if leak in text]
    return found


# --------------------------------------------------------------------------- the rule


def test_a_name_is_the_wrapper_s() -> None:
    for name in ("rehearsal", "r2", "A-b_c", "x" * 64):
        assert context_name(name), name
    for name in ("", "config", "-h", "_x", "../x", "a b", "a.b", "x" * 65, "ré"):
        assert not context_name(name), name
    assert context_file("rehearsal") == "/etc/dsql-fallback-replicator/rehearsal.yaml"


def test_the_context_is_taken_only_for_its_own_file(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stray DFR_CONTEXT never makes a screen name a file the command does not read."""
    monkeypatch.setattr(runnable, "CONTEXT", None)
    assert set_context(NAME, HOST_CONFIG) is None
    assert set_context(NAME, "/etc/dsql-fallback-replicator/other.yaml") is None
    assert set_context("config", HOST_CONFIG) is None
    assert set_context("../x", "/etc/dsql-fallback-replicator/../x.yaml") is None
    assert set_context(None, context_file(NAME)) is None
    assert shown("dfr status") == "dfr status"
    assert set_context(NAME, context_file(NAME)) == NAME
    assert in_context(context_file(NAME)) and not in_context(HOST_CONFIG)
    assert set_context(None, context_file(NAME)) is None and runnable.CONTEXT is None


def test_shown_names_the_context(rehearsal: Path) -> None:
    assert shown("dfr") == HEAD
    assert shown("dfr status --verbose") == f"{HEAD} status --verbose"
    assert shown("dfr config set a.b=1") == f"{HEAD} config set a.b=1"
    # The words that drive the service get it too: the wrapper runs them as dfr, which refuses them;
    # start (and restart) is a rehearsal's foreground run (the review of batch D, D-UX-1).
    for word in ("stop", "disable", "teardown", "service status"):
        assert shown(f"dfr {word}") == f"{HEAD} {word}"
    for word in ("start", "restart", "start --yes"):
        assert shown(f"dfr {word}") == f"{HEAD} run"
    # The host's alone, the service's own configure --rehearsal and one that names it already.
    for text in ("dfr logs --errors", "dfr --version --verbose", "dfr help status",
                 "dfr configure --rehearsal r2", f"{HEAD} status", "dfr --config=r2 status"):
        assert shown(text) == text
    # The program's own forms for the context's file: the short one.
    assert shown(program_command(str(rehearsal), "config", "set", "a=1").text) == f"{HEAD} config set a=1"
    assert shown(f"{BINARY} {rehearsal} config") == f"{HEAD} config"
    # Any other line, and another file's form, as it is.
    for text in ("sudo systemctl status dsql-fallback-replicator", "cd ~/dfr-setup && ./dfr-run clone",
                 program_command("/srv/other.yaml", "run").text, "dfrx status"):
        assert shown(text) == text


def test_the_context_is_not_the_command_s_words(rehearsal: Path) -> None:
    """The asking guard and the leaf a command is read as skip the wrapper's option."""
    assert without_context(["--config", NAME, "status", "--watch"]) == ["status", "--watch"]
    assert without_context([f"--config={NAME}", "status"]) == ["status"]
    assert without_context(["status"]) == ["status"]
    assert asks(Command(f"{HEAD} status --watch")) and asks(Command(f"{HEAD} run"))
    assert not asks(Command(f"{HEAD} status")) and not asks(Command(f"{HEAD}"))
    assert asks(dfr("status", "--watch"))
    # A rehearsal's command is wrapped as it is printed.
    assert output.wrap_command(dfr("status", "--verbose").text) == [f"    {HEAD} status --verbose"]


# --------------------------------------------------------------------------- the screens


def test_dfr_alone_names_the_context(tmp_path: Path, rehearsal: Path) -> None:
    for change in ({}, {"text": "source: 3\n"}):
        world = alone.World(tmp_path.resolve(), service=False)
        assert world.path == rehearsal
        for key, value in change.items():
            setattr(world, key, value)
        _, text = world.run()
        assert printed(text) and context_problems(text) == [], text
        assert rendered_problems(text, tolerate=()) == [], text
        _, document = world.run(as_json=True)
        texts = dfr_texts(json.loads(document))
        assert texts and outside(texts) == [], texts
        rehearsal.unlink()


@pytest.mark.parametrize(("state", "changes"), [("READY", {}), ("DEGRADED", {"holds": 2}),
                                                ("BROKEN", {"alive": False})])
def test_status_names_the_context(rehearsal: Path, state: str, changes: dict[str, Any]) -> None:
    report = status_cmd.assemble(status.CFG, status.inputs(**changes), config_label=str(rehearsal), now=status.NOW)
    for verbose in (False, True):
        text = status_cmd.render(report, verbose=verbose)
        assert state in text and context_problems(text) == [], text
        assert rendered_problems(text, tolerate=()) == [], text
    # No More: line (the 2026-12-18 redesign): a next: names the context, as every command does.
    assert "More:" not in status_cmd.render(report)
    texts = dfr_texts(status_cmd.to_json(report))
    assert outside(texts) == [], texts
    if state == "BROKEN":
        # Its start is its foreground run under the context, and its journal its terminal (D-UX-1);
        # a start typed anyway is refused with the same way.
        shown_text = status_cmd.render(report)
        assert shown_text.splitlines()[-2:] == ["next: [host] start replication in a terminal of its own:",
                                                f"    {HEAD} run"]
        assert f"{HEAD} start" not in shown_text and "dfr logs" not in shown_text
        with pytest.raises(ReplicatorError) as refused:
            refuse_other_config("start", str(rehearsal))
        assert [c.text for c in refused.value.commands] == [program_command(str(rehearsal), "run").text]
        assert f"    {HEAD} run" in output.format_error(refused.value)


def test_without_the_context_status_names_no_command_for_verbose(tmp_path: Path) -> None:
    """The program run with a rehearsal's file directly (no wrapper, or an alias of before batch D):
    dfr status --verbose would read the service's (D12)."""
    assert runnable.CONTEXT is None
    report = status_cmd.assemble(status.CFG, status.inputs(), config_label=str(tmp_path / "rehearsal.yaml"),
                                 now=status.NOW)
    # No More: line any more (the 2026-12-18 redesign), so none that would read the service's.
    assert "--verbose" not in status_cmd.render(report) and "More:" not in status_cmd.render(report)
    service = status_cmd.assemble(status.CFG, status.inputs(), config_label=HOST_CONFIG, now=status.NOW)
    assert "More:" not in status_cmd.render(service)


def test_an_error_and_a_bug_name_the_context(rehearsal: Path) -> None:
    err = ReplicatorError("the stream is not there", action="see what the host says",
                          commands=(dfr("status"), dfr("logs", "--errors"),
                                    program_command(str(rehearsal), "config", "set", "a.b=1")))
    text = output.format_error(err)
    # The journal is the service's: a rehearsal's replicator logs to its terminal (D-UX-1). One
    # next: on the screen, its first step (the 2026-12-18 skeleton); the full rendering has the
    # rest.
    assert printed(text) == [f"{HEAD} status"], text
    assert printed(output.format_error(err, verbose=True)) == [f"{HEAD} status", f"{HEAD} config set a.b=1"]
    assert "(a rehearsal's replicator logs to its own terminal, not the service's journal):" in " ".join(text.split())
    assert context_problems(text) == []
    found = bug(ReplicatorError("unexpected internal error: a bug in dfr"), Written("/var/log/x.txt"), write=True,
                stands=Command("dfr"))
    text = output.format_error(found)
    assert printed(text) == [HEAD, "dfr --version --verbose"], text
    assert context_problems(text) == []


def test_a_usage_error_names_the_context(rehearsal: Path, monkeypatch: pytest.MonkeyPatch,
                                         capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv(runnable.CONTEXT_ENV, NAME)
    monkeypatch.setenv("DFR_WRAPPER", "1")
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    with pytest.raises(SystemExit) as stop:
        main([str(rehearsal), "status", "--verbse"])
    assert stop.value.code not in (0, None)
    err = capsys.readouterr().err
    assert HEAD in err and context_problems(err) == [], err
    # Another file than the name's: not that name's context (the wrapper never gives one so); a
    # file next to the service's is its own name's (D-C3 of batch D's review), one elsewhere none.
    with pytest.raises(SystemExit):
        main([str(rehearsal.with_name("other.yaml")), "status", "--verbse"])
    err = capsys.readouterr().err
    assert HEAD not in err and "dfr --config other status --help" in err and runnable.CONTEXT == "other", err
    with pytest.raises(SystemExit):
        main([str(rehearsal.parent / "elsewhere" / "other.yaml"), "status", "--verbse"])
    err = capsys.readouterr().err
    assert "--config" not in err and runnable.CONTEXT is None, err


def test_the_program_run_with_a_rehearsal_s_file_names_its_own_commands(
        rehearsal: Path, minimal: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str]) -> None:
    """The program run with a rehearsal's file, no DFR_CONTEXT (the alias of before batch D): its
    screens' config commands are the rehearsal's, never a bare dfr config set of the service's file
    (the review of batch D, D-C3): init's TLS warning, for one."""
    from dsql_fallback_replicator.cli import init_checks
    from dsql_fallback_replicator.config.model import ReplicatorConfig

    monkeypatch.delenv(runnable.CONTEXT_ENV, raising=False)
    monkeypatch.setenv("DFR_ACTIVITY", "off")
    monkeypatch.setattr(runnable, "CONTEXT", None)
    with pytest.raises(SystemExit):
        main([str(rehearsal), "status", "--verbse"])
    capsys.readouterr()
    assert runnable.CONTEXT == NAME
    minimal["target"]["tls"] = "require"
    checks = output.Checklist()
    init_checks.tls(ReplicatorConfig.model_validate(minimal), checks)
    text = checks.render()
    assert f"{HEAD} config set target.tls=verify-full" in printed(text), text
    assert context_problems(text) == [], text


def test_the_setup_host_screens_name_the_context(rehearsal: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """dfr setup tools and dfr setup FORM typed in a terminal on the host: the command is the
    rehearsal's own; the admin shell's block is as it is (its scripts carry no context: D12).
    dfr setup tools names no command since the 2026-12-18 redesign (G12-14: its line 1 is the
    service's and a rehearsal's alike), nor dfr setup FORM since the 2026-12-19 retest (31, 80):
    each block fetches the rehearsal's own file."""
    from dsql_fallback_replicator import host

    monkeypatch.setattr(host, "ec2_instance_id", lambda: "i-0123456789abcdef0")
    text = "\n".join(commands._tools_screen(status.CFG, str(rehearsal)))
    assert text.splitlines()[0] == commands.TOOLS_FOR and f"{HEAD} setup tools" not in " ".join(text.split()), text
    assert f"F={rehearsal}" in [line.strip() for line in text.splitlines()] and "$F setup tools --packed" in text, text
    assert outside(printed(text)) == [], text
    # dfr setup clone: the same shape (problems 31 and 80), its block the rehearsal's file.
    text = "\n".join(commands._instead_of_the_script(status.CFG, "clone", str(rehearsal)))
    assert text.splitlines()[0] == "the clone script for the admin shell: it needs admin AWS credentials", text
    assert f"F={rehearsal}" in [line.strip() for line in text.splitlines()] and outside(printed(text)) == [], text



def test_the_activity_log_reads_a_rehearsal_s_command_after_its_context() -> None:
    """The log keeps the words typed, ``--config NAME`` first; a setup line is still read as its form."""
    from dsql_fallback_replicator import activity

    assert activity._setup_form(f"--config {NAME} setup clone") == "clone"
    assert activity._setup_form(f"--config {NAME} --debug setup") == "prepare"
    assert activity._setup_form(f"--config {NAME} status") is None


# --------------------------------------------------------------------------- the review of batch D


_REFUSED = ("start", "stop", "restart", "disable", "service", "teardown")


def refused_printed(text: str) -> list[str]:
    """A printed command the context refuses (D-UX-1): the wrapper runs it as dfr, which refuses a
    rehearsal's start, stop and teardown; a rehearsal's start is its run, its stop Ctrl-C."""
    return [command for command in printed(text) if command.split()[1:4][:2] == ["--config", NAME]
            and len(command.split()) > 3 and command.split()[3] in _REFUSED]


def test_no_screen_under_the_context_prints_a_command_it_refuses(tmp_path: Path, rehearsal: Path) -> None:
    for changes in ({}, {"holds": 2}, {"alive": False}):
        report = status_cmd.assemble(status.CFG, status.inputs(**changes), config_label=str(rehearsal),
                                     now=status.NOW)
        for verbose in (False, True):
            text = status_cmd.render(report, verbose=verbose)
            assert refused_printed(text) == [], text
    err = ReplicatorError("checkpoint reset refused: replication is on", action="stop replication first, then reset",
                          commands=(dfr("stop"),))
    text = output.format_error(err)
    assert printed(text) == [] and refused_printed(text) == []
    assert ("next: stop replication first, then reset; Ctrl-C in its terminal stops a rehearsal's replicator"
            in " ".join(text.split()))
    # Its stop typed anyway says how to stop a foreground run, with no command to run.
    with pytest.raises(ReplicatorError) as refused:
        refuse_other_config("stop", str(rehearsal))
    assert refused.value.commands == () and "Ctrl-C in its terminal" in str(refused.value.action)
    world = alone.World(tmp_path.resolve(), service=False)
    _, text = world.run()
    assert refused_printed(text) == [], text


def test_before_its_clone_a_rehearsal_is_told_of_its_own_clone(tmp_path: Path, rehearsal: Path) -> None:
    """Not the cut over day's: a rehearsal's clone comes once the CDC stream is ACTIVE (D-UX-1)."""
    from dsql_fallback_replicator import host_state

    world = alone.World(tmp_path.resolve(), service=False)
    _, text = world.run()
    flat = " ".join(text.split())
    if "no clone" in flat:
        assert "made on the cut over day" not in flat and "once the migration's replication has stopped" not in flat
        assert host_state.REHEARSAL_NO_CLONE_STATE in flat or "rehearsal clone" in flat


def test_the_more_lines_name_the_context(rehearsal: Path) -> None:
    """D-C2: the More lines built as text pass through shown too."""
    from datetime import timedelta

    from dsql_fallback_replicator.cli import admin_checkpoint, config_cmd
    from dsql_fallback_replicator.meta.checkpoint import CheckpointRow

    # dfr config's view has no More line since the 2026-12-18 redesign: its one next: is bare dfr
    # for its file, which names the context too.
    import copy
    import io

    import yaml

    from .conftest import _MINIMAL

    data = copy.deepcopy(_MINIMAL)
    data["observability"] = {"activity_log": None}
    rehearsal.write_text(yaml.safe_dump(data))
    rehearsal.chmod(0o640)
    out = io.StringIO()
    assert config_cmd.run_config("view", config_path=str(rehearsal), file=None, label=None, keys=[],
                                 assignments=[], changed=False, as_json=False, by=None, environ={}, out=out,
                                 err=io.StringIO(), stdin=io.StringIO(), verbose=False) == 0
    assert out.getvalue().endswith(f"\nnext: [host] see what is left to do:\n    {HEAD}\n"), out.getvalue()
    row = CheckpointRow("shardId-000000000001", parent_shard_ids=(), sequence_number="1", last_ts_ns=None,
                        last_arrival_at=status.NOW - timedelta(seconds=20), caught_up_at=None, closed=False,
                        lease_owner=None, committed_at=None, reset_position=None, reset_at=None)
    # No screen points to --verbose any more (the 2026-12-18 skeleton): the checkpoints have no More:.
    assert not any(line.startswith("More:") for line in admin_checkpoint.show_lines([row], status.NOW))


def test_every_more_line_of_a_command_goes_through_shown() -> None:
    """A sweep of the source (D-C2): no ``More:`` line names a dfr command as fixed text (``"More:
    dfr …``) or from a command's ``.text`` (``f"More: {x_command().text}``) without ``shown``; the
    words of the host alone (``SERVICE_ONLY``) excepted. Only a string's own text counts (a quote
    just before ``More:``): a docstring's or comment's example, and a width measured (``len(``),
    print nothing."""
    root = Path(__file__).resolve().parents[2] / "src" / "dsql_fallback_replicator"
    fixed = re.compile(r"[\"']More: dfr (\S+)")
    built = re.compile(r"[\"']More: \{(?!shown\()[^}]*(?:_command\(|\.text)")
    found = []
    for path in root.rglob("*.py"):
        for number, line in enumerate(path.read_text().splitlines(), 1):
            if "len(" in line:
                continue
            m = fixed.search(line)
            if m and m.group(1) not in SERVICE_ONLY:
                found.append(f"{path.name}:{number}: {line.strip()}")
            if built.search(line):
                found.append(f"{path.name}:{number}: {line.strip()}")
    assert found == [], found


def test_a_rehearsal_s_clone_script_ends_with_its_own_next_step() -> None:
    """D-SAFE-4: the clone's script printed for a rehearsal's file names dfr --config NAME, never
    dfr start (the service's), in its last step and in the steps it leaves to the operator."""
    from dsql_fallback_replicator.cli import setup_cmd

    from .setup_harness import INSTANCE, clone_config

    script = setup_cmd.render_clone(clone_config(), context_file(NAME), role="dfr-host", instance_id=INSTANCE,
                                    host_groups=["sg-0aaa1111bbbb2222c"])
    printed_commands = [line.split("cmd ", 1)[1] for line in script.splitlines() if "cmd dfr" in line]
    assert printed_commands and all(text.startswith(f"dfr --config {NAME}") for text in printed_commands), \
        printed_commands
    assert "cmd dfr start" not in script and "start replication" not in script
    service = setup_cmd.render_clone(clone_config(), HOST_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                     host_groups=["sg-0aaa1111bbbb2222c"])
    assert "cmd dfr start" in service
