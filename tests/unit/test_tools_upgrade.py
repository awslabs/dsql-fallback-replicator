# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin shell's tools after a host upgrade (S35; V3 and V4 of the 2026-12-08 changes).

The host's ``dfr setup`` (the preparation form) notes ``tools N`` in its activity line, N this
host's ``surface.TOOLS_VERSION``; the preparation it prints writes dfr-fetch and dfr-run with
``# dfr-tools N``. When the newest preparation line has older tools (an admin shell whose tools
came from the host before its upgrade, ``TOOLS_VERSION - 1`` being the version before), ``dfr``
alone gives the tools-only block first, then the admin-shell step under ``then:``; status, check
and init before the clone give the same where their step is the admin shell's. Once the
tools-only block ran (its ``dfr setup`` line notes this host's tools), the step comes alone.

Written against ``surface.TOOLS_VERSION``, never a literal: an upgrade of the tools changes no
test here. V4: the note says where the tools are, ``admin shell`` once.
"""

from __future__ import annotations

import base64
import gzip
import io
import json
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator import activity, host_state
from dsql_fallback_replicator.cli import check_cmd, init_cmd, next_cmd, status_cmd, surface
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.next_cmd import KinesisRead
from dsql_fallback_replicator.cli.output import next_lines
from dsql_fallback_replicator.cli.report import render_text
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.source.aws import CdcStreamInfo

from .conftest import KINESIS_ARN
from .runnable_checks import rendered_problems
from .setup_harness import CLUSTER, KINESIS
from .test_next_step import BLOCK_END, World, _cdc, _check_screen, _command_lines
from .test_no_clone import DENIED, Aws, Unopened
from .test_not_yet import Cdc, service  # noqa: F401 - the fixture

utc = timezone.utc
# The admin shell's tools that ask to be written again: none noted (before S35), and every
# version before this host's; the version before it first (the upgrade the 2026-12-08 changes make).
OLD: list[Optional[int]] = [surface.TOOLS_VERSION - 1, None, *range(1, surface.TOOLS_VERSION - 1)]
# The heading of the tools-only block at column 0 (V4), as dfr, status, check and init print it.
HEADING = ["next: [admin shell] the tools in ~/dfr-setup are older than this", "host's: write them again:"]
TOOLS_RUN = "      DFR_TOOLS_ONLY=yes bash dfr-prepare.sh"
STEPS = {"clone": "cd ~/dfr-setup && ./dfr-run clone", "prepare": "cd ~/dfr-setup && ./dfr-run prepare",
         "stream": "cd ~/dfr-setup && ./dfr-run stream", "teardown": "cd ~/dfr-setup && ./dfr-run teardown"}
PREPARED_AT = datetime(2026, 12, 2, 9, 0, tzinfo=utc)


@pytest.fixture(autouse=True)
def _no_notes() -> Iterator[None]:
    activity._notes.clear()
    yield
    activity._notes.clear()


def _host(world: World, step: str, tools: Optional[int]) -> World:
    """A host whose next step is the admin shell's ``step``, after a preparation printed with
    ``tools`` (None: no tools note)."""
    world.clone_of()
    world.setup_line(PREPARED_AT, tools=tools)
    if step == "prepare":
        world.kinesis = KinesisRead("missing", f"Kinesis stream {KINESIS_ARN} does not exist")
    elif step == "stream":
        world.cdc = _cdc("FAILED")
    elif step == "teardown":
        world.teardown(PREPARED_AT + timedelta(hours=1))
    return world


def test_the_note_says_where_the_tools_are() -> None:
    """V4: "the admin shell's tools are older than this host's version" said "admin shell" twice
    after the tag. No line of the heading ends at the note's own colon (a line ending in ":"
    reads as the end of the label)."""
    assert next_cmd.TOOLS_NOTE == "the tools in ~/dfr-setup are older than this host's: write them again"
    lines = next_lines(next_cmd.TOOLS_NOTE, (), block=("echo a", "echo b"))
    assert lines[:2] == HEADING
    assert " ".join(lines[:2]).count("admin shell") == 1


@pytest.mark.parametrize("step", sorted(STEPS))
@pytest.mark.parametrize("tools", OLD)
def test_old_tools_get_the_tools_only_block_before_each_admin_shell_step(tmp_path: Path, step: str,
                                                                         tools: Optional[int]) -> None:
    world = _host(World(tmp_path), step, tools)
    code, text = world.run()
    assert code == 0, text
    _check_screen(text)
    lines = text.splitlines()
    heading = lines.index(HEADING[0])
    assert lines[heading - 1] == "" and lines[heading + 1] == HEADING[1], text
    run = lines.index(TOOLS_RUN)
    assert lines[run + 1] == f"    {BLOCK_END}" and lines[run + 2].startswith("  -- to here ")
    assert lines[run + 3].startswith("then: [admin shell] ") and lines[-1] == f"    {STEPS[step]}", text
    assert "./dfr-run prepare --local" not in text                  # the tools only: nothing is created
    assert activity._notes == [f"next: {STEPS[step]}"]
    document = json.loads(world.run(as_json=True)[1])
    assert document["next"]["where"] == "admin shell" and document["next"]["note"] == next_cmd.TOOLS_NOTE
    assert [c["text"] for c in document["then"]["commands"]] == [STEPS[step]]


@pytest.mark.parametrize("step", sorted(STEPS))
@pytest.mark.parametrize("tools", [surface.TOOLS_VERSION, surface.TOOLS_VERSION + 1])
def test_this_host_s_tools_work_in_every_form(tmp_path: Path, step: str, tools: int) -> None:
    """The newest preparation line has this host's tools (or a later host's): the step alone."""
    world = _host(World(tmp_path), step, tools)
    _, text = world.run()
    _check_screen(text)
    assert "DFR_TOOLS_ONLY" not in text and "older than this" not in text
    assert _command_lines(text) == [STEPS[step]], text


def test_the_upgrade_path_through_the_real_dfr_setup_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                          capsys: pytest.CaptureFixture[str]) -> None:
    """An admin shell whose tools are the version before this host's: the tools-only block, then
    the clone's script. Its block sends ``dfr setup tools --packed`` (``dfr setup --tools-only``
    before the packed transport), whose line (written here by the command itself) notes this
    host's tools without being a preparation: then the clone's script alone."""
    from dsql_fallback_replicator import host

    world = World(tmp_path)
    world.clone_of()
    assert world.config is not None
    world.config["observability"] = {"activity_log": str(world.log)}
    world.setup_line(PREPARED_AT, tools=surface.TOOLS_VERSION - 1)
    _, text = world.run()
    assert text.splitlines()[2:4] == HEADING and text.splitlines()[-1] == f"    {STEPS['clone']}", text
    # What the tools-only block sends through Session Manager: the preparation form for the
    # tools alone, packed (its line no preparation's: the review of V1-V7, F1).
    assert "--parameters 'commands=[\"/usr/local/bin/dfr setup tools --packed\"]' \\" in [
        line.strip() for line in text.splitlines()]
    monkeypatch.setenv("SUDO_USER", "ssm-user")
    # main() points the process's activity log at the file's (activity.configure): put it back after.
    monkeypatch.setattr(activity.current, "path", activity.current.path)
    monkeypatch.setattr(activity.current, "verbose", activity.current.verbose)
    monkeypatch.setattr(host, "instance_role", lambda: None)
    monkeypatch.setattr(host, "ec2_instance_id", lambda: None)
    world.write()
    assert main([str(world.path), "setup", "tools", "--packed"]) == 0
    script = gzip.decompress(base64.b64decode(capsys.readouterr().out)).decode()
    assert script.rstrip("\n").endswith("# dfr-end") and "DFR_TOOLS_ONLY" in script
    newest = activity.setup_lines(activity.Settings(path=str(world.log)))[-1]
    assert (newest.form, newest.tools) == (activity.TOOLS_FORM, surface.TOOLS_VERSION)
    activity._notes.clear()
    _, text = world.run()
    assert "DFR_TOOLS_ONLY" not in text and _command_lines(text) == [STEPS["clone"]], text


def _tools_only_line(world: World, at: datetime) -> None:
    """The line the tools-only block's dfr setup tools --packed writes on the host: this host's tools."""
    with world.log.open("a") as handle:
        handle.write(activity.line(["setup", "tools", "--packed"],
                                   result=f"exit 0 · 0.4s · tools {surface.TOOLS_VERSION}", now=at,
                                   user="ssm-user") + "\n")


@pytest.mark.parametrize("tools", OLD)
def test_the_tools_only_block_between_a_teardown_s_two_parts_keeps_the_record(tmp_path: Path,
                                                                              tools: Optional[int]) -> None:
    """The review of V1-V7, F1: a host prepared with older tools, its host part taken down: dfr
    gives the tools-only block, then ./dfr-run teardown. The block's line (dfr setup --tools-only)
    is no preparation: the record stands, so dfr then gives ./dfr-run teardown alone (never the
    clone's script), and once the AWS part is done, taken down (never ./dfr-run prepare)."""
    world = _host(World(tmp_path), "teardown", tools)
    _, text = world.run()
    assert HEADING[0] in text.splitlines() and text.splitlines()[-1] == f"    {STEPS['teardown']}", text
    _tools_only_line(world, PREPARED_AT + timedelta(hours=2))
    settings = activity.Settings(path=str(world.log))
    assert activity.setup_lines(settings)[-1].form == activity.TOOLS_FORM
    assert host_state.current_teardown(world.state_dir, config_path=world.path, settings=settings) is not None
    code, text = world.run()
    assert code == 0 and text.startswith("the host part was taken down at "), text
    assert _command_lines(text) == [STEPS["teardown"]] and "older than this" not in text, text
    assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "teardown_aws_next"
    for gone in ("missing", "denied"):
        world.kinesis = KinesisRead(gone, f"Kinesis stream {KINESIS_ARN} is gone")
        code, text = world.run()
        assert code == 0 and text.startswith("taken down: both parts are done"), text
        assert _command_lines(text) == [] and "./dfr-run" not in text, text
        assert json.loads(world.run(as_json=True)[1])["data"]["state"] == "taken_down"


def test_verbose_names_the_tools_only_block_s_line(tmp_path: Path) -> None:
    world = _host(World(tmp_path), "clone", surface.TOOLS_VERSION - 1)
    _tools_only_line(world, PREPARED_AT + timedelta(hours=1))
    _, text = world.run(verbose=True)
    flat = " ".join(text.split())
    assert (f"setup at 2026-12-02 09:00 UTC, tools {surface.TOOLS_VERSION - 1}; tools {surface.TOOLS_VERSION} "
            "written 2026-12-02 10:00 UTC") in flat, text
    assert "older than this" not in text and _command_lines(text) == [STEPS["clone"]], text


# ----------------------------------------------------------------------------- status, check and init before the clone


def _log(tmp_path: Path, tools: Optional[int]) -> None:
    log = tmp_path / "activity.log"
    result = "exit 0 · 0.4s" + (f" · tools {tools}" if tools else "")
    log.write_text(activity.line(["setup"], result=result, now=PREPARED_AT, user="ssm-user") + "\n")
    activity.current = activity.Settings(path=str(log))


def _client(step: str) -> Any:
    if step == "prepare":
        return Aws(DENIED)
    if step == "stream":
        return Cdc(CdcStreamInfo(CLUSTER, "s-0123", "FAILED", error="the role was deleted", kinesis_arn=KINESIS))
    return Aws()


@pytest.mark.parametrize("step", ["clone", "prepare", "stream"])
@pytest.mark.parametrize("tools", OLD)
def test_status_check_and_init_give_the_tools_only_block_first(tmp_path: Path, step: str, tools: Optional[int],
                                                               service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    """Their admin-shell steps before the clone: the clone's script (the AWS side there), the
    preparation again (after a preparation line), a new CDC stream; each after the tools-only
    block, as dfr gives it."""
    cfg, path = service
    _log(tmp_path, tools)
    state = tmp_path / "state"
    missing = host_state.before_clone(cfg, str(path), aws=_client(step), state_dir=state)
    assert missing is not None and missing.block_note == next_cmd.TOOLS_NOTE, missing
    assert missing.block[-1] == BLOCK_END and [c.text for c in missing.then] == [STEPS[step]]
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(state, aws=_client(step)), config_label=str(path), out=out)
    report = check_cmd.full_check_report(cfg, Unopened(state, aws=_client(step)), config_label=str(path))
    init_out = io.StringIO()       # init too (the review of V1-V7, F4)
    init_cmd.run_init(cfg, Unopened(state, aws=_client(step)), config_label=str(path), out=init_out)
    assert "init cannot run yet" in init_out.getvalue(), init_out.getvalue()
    for screen in (out.getvalue(), render_text(report, title=False), init_out.getvalue()):
        lines = screen.splitlines()
        heading = lines.index(HEADING[0])
        assert lines[heading - 1] == "" and lines[heading + 1] == HEADING[1], screen
        assert f"    {STEPS[step]}" in lines[lines.index(TOOLS_RUN):], screen
        assert rendered_problems(screen, strict_width=True) == [], screen


@pytest.mark.parametrize("step", ["clone", "prepare", "stream"])
def test_status_check_and_init_with_this_host_s_tools_give_the_step_alone(
        tmp_path: Path, step: str, service: tuple[ReplicatorConfig, Path]) -> None:  # noqa: F811
    cfg, path = service
    _log(tmp_path, surface.TOOLS_VERSION)
    missing = host_state.before_clone(cfg, str(path), aws=_client(step), state_dir=tmp_path / "state")
    assert missing is not None and not missing.block and missing.then == ()
    assert [c.text for c in missing.commands] == [STEPS[step]]
    out = io.StringIO()
    status_cmd.run_status(cfg, Unopened(tmp_path / "state", aws=_client(step)), config_label=str(path), out=out)
    assert "DFR_TOOLS_ONLY" not in out.getvalue() and f"\n    {STEPS[step]}\n" in out.getvalue()
