# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The packed transport's host side (benchmark rank 15): ``dfr setup FORM --packed`` prints the
script gzip -9 then base64 (``setup_cmd.packed``), which Session Manager's 24,000-character cut no
longer binds; a plain fetch form past ``SSM_SAFE`` that would reach an older client through
Session Manager is refused on stderr with the block that writes this host's tools, never cut;
``host.via_session_manager`` tells Run Command from a terminal, SSH or a machine off EC2 through
/proc; ``dfr setup tools`` is the tools-only block's words, a form of dfr setup's own since batch
C (benchmark rank 7 (a); a machine's alias before, listed nowhere)."""

from __future__ import annotations

import base64
import gzip
import re
from pathlib import Path
from typing import Optional

import pytest

from dsql_fallback_replicator import activity, host, runnable
from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms, surface
from dsql_fallback_replicator.cli.main import parse_args
from dsql_fallback_replicator.cli.next_cmd import TOOLS_NOTE
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.host_state import AWS_BLOCK_NOTE

from .runnable_checks import rendered_problems
from .setup_harness import (INSTANCE, OVER_SSH, RUN_COMMAND, SERVICE_CONFIG, clone_config, fake_proc,
                            host_setup)
from .test_setup_forms import record
from .test_setup_scripts import LONG_PATH, LONG_ROLE, MATRIX, SSM_SAFE, WIRE_VALUES, _large, _wire, _with_schema

REGION = "ap-northeast-2"
# A rehearsal's path long enough that its clone is over SSM_SAFE plain with the longest role.
LONGER = "/etc/dsql-fallback-replicator/rehearsal-" + "x" * 150 + ".yaml"
# Off EC2 the clone has no instance's values: a longer path still.
LONGEST = "/etc/dsql-fallback-replicator/rehearsal-" + "x" * 700 + ".yaml"
CFG = _large("aurora-mysql", "aurora", "two-secrets")


def unpacked(text: str) -> str:
    return gzip.decompress(base64.b64decode(text)).decode()


def _teardown_record(cfg: ReplicatorConfig, **changes: object) -> object:
    return record(role=LONG_ROLE, kinesis_stream_arn=cfg.source.kinesis_stream_arn,
                  clone="ecommerce-production-fallback", original="ecommerce-production", **changes)


def _plain(cfg: ReplicatorConfig, form: str, config: str) -> str:
    """The script dfr setup prints for ``form``, as the host renders it (not through _emit)."""
    if form == "prepare":
        return setup_cmd.render_cli(cfg, config, role=LONG_ROLE, instance_id=INSTANCE)
    if form == "clone":
        return setup_cmd.render_clone(cfg, config, role=LONG_ROLE, instance_id=INSTANCE,
                                      host_groups=["sg-0aaa1111bbbb2222c"])
    if form == "stream":
        return setup_forms.render_stream(cfg, config, role=LONG_ROLE, instance_id=INSTANCE)
    return setup_forms.render_teardown(cfg, config, record=_teardown_record(cfg))


# --------------------------------------------------------------------------- host.via_session_manager


@pytest.mark.parametrize("agent", host.SSM_AGENT)
def test_an_agent_among_the_ancestors_is_session_manager(tmp_path: Path, agent: str) -> None:
    """Each of the agent's four names, as /proc keeps them (15 characters), as the nearest
    ancestor or further up."""
    proc = fake_proc(tmp_path, ((30, "python3"), (20, "sudo"), (10, agent)))
    assert host.via_session_manager(str(proc), 30) is True
    assert len(agent) == 15 and any(name.startswith(agent) for name in (
        "amazon-ssm-agent", "ssm-agent-worker", "ssm-document-worker", "ssm-session-worker"))


def test_run_command_s_chain_is_seen_and_ssh_s_is_not(tmp_path: Path) -> None:
    assert host.via_session_manager(str(fake_proc(tmp_path / "a", RUN_COMMAND)), RUN_COMMAND[0][0]) is True
    assert host.via_session_manager(str(fake_proc(tmp_path / "b", OVER_SSH)), OVER_SSH[0][0]) is False


def test_a_name_with_a_parenthesis_and_spaces_is_read_whole(tmp_path: Path) -> None:
    """The name is between the first ( and the last ): a process may name itself ``a) b (c``."""
    proc = fake_proc(tmp_path, ((30, "x) 1 (y"), (20, "ssm-document-wo")))
    assert host.via_session_manager(str(proc), 30) is True
    proc = fake_proc(tmp_path / "other", ((30, "ssm) S 20 (z"),))
    assert host.via_session_manager(str(proc), 30) is False


def test_an_unreadable_proc_cannot_tell(tmp_path: Path) -> None:
    """Not Linux, or hidepid hides root's processes: None, which the refusal reads as yes."""
    assert host.via_session_manager(str(tmp_path / "missing"), 30) is None
    proc = fake_proc(tmp_path, ((30, "python3"), (20, "sudo")))
    (proc / "20" / "stat").unlink()                                 # a parent hidden from us
    assert host.via_session_manager(str(proc), 30) is None
    (proc / "20" / "stat").write_text("garbage")
    assert host.via_session_manager(str(proc), 30) is None


def test_a_loop_of_parents_ends(tmp_path: Path) -> None:
    proc = tmp_path / "proc"
    for pid, parent in ((30, 20), (20, 30)):
        (proc / str(pid)).mkdir(parents=True)
        (proc / str(pid) / "stat").write_text(f"{pid} (loop) S {parent} 0 0\n")
    assert host.via_session_manager(str(proc), 30) is False


def test_this_process_on_this_machine_is_no_session_manager() -> None:
    """The defaults: this pid in /proc, which a Mac has not (None) and Linux has (no agent here)."""
    assert host.via_session_manager() in (None, False)


# --------------------------------------------------------------------------- dfr setup --packed


@pytest.mark.parametrize("form", ["prepare", "clone", "stream", "teardown"])
def test_packed_prints_the_script_gzip_then_base64(tmp_path: Path, form: str) -> None:
    """Through Session Manager and past SSM_SAFE plain: --packed gets the whole script, never the
    refusal, in lines of 76."""
    words = ["setup"] if form == "prepare" else ["setup", form]
    cfg = _with_schema(CFG, "c" * 63) if form == "teardown" else CFG
    done = host_setup(tmp_path, cfg, [*words, runnable.PACKED], config=LONGER, role=LONG_ROLE,
                      record=_teardown_record(cfg))
    assert done.code == 0 and done.err == "", done.err
    plain = host_setup(tmp_path, cfg, words, config=LONGER, role=LONG_ROLE, record=_teardown_record(cfg),
                       ancestors=OVER_SSH)
    assert unpacked(done.out) == plain.out and plain.out.endswith(runnable.SCRIPT_END + "\n")
    assert all(len(line) <= 76 for line in done.out.splitlines()) and done.out.isascii()
    assert len(done.out) < len(plain.out.encode()) * 0.6


def test_packed_prints_base64_on_a_terminal_too_but_the_admin_shell_forms_give_the_block_there(
        tmp_path: Path) -> None:
    """Where --packed prints base64 (P11 b): everywhere it is asked, but the admin-shell forms typed
    on the host's EC2 terminal give the block screen, with --packed or without: prepare and clone,
    stream and teardown since batch C (benchmark rank 7 (b)), and setup tools."""
    sql = host_setup(tmp_path, clone_config(), ["setup", "sql", "--packed"], stdout_terminal=True, stdin="terminal")
    assert sql.code == 0 and unpacked(sql.out) != ""
    for words in (["setup", "--packed"], ["setup", "clone", "--packed"], ["setup", "stream", "--packed"],
                  ["setup", "teardown", "--packed"], ["setup", "tools", "--packed"]):
        screen = host_setup(tmp_path, clone_config(), words, stdout_terminal=True, stdin="terminal", record=record())
        assert screen.code == 0 and "-- copy from here" in output.plain(screen.out), words
        assert "# dfr-end" not in screen.out and "H4sI" not in screen.out
    off_ec2 = host_setup(tmp_path, clone_config(), ["setup", "clone", "--packed"], stdout_terminal=True,
                         stdin="terminal", instance=None)
    assert unpacked(off_ec2.out).endswith("# dfr-end\n")


def test_ddl_and_the_other_forms_go_out_packed_too(tmp_path: Path) -> None:
    """Every form goes through one output path (_emit, P11 d): --packed packs ddl and sql too."""
    for form in ("ddl", "sql"):
        plain = host_setup(tmp_path, clone_config(), ["setup", form])
        done = host_setup(tmp_path, clone_config(), ["setup", form, "--packed"])
        assert done.code == plain.code == 0 and unpacked(done.out) == plain.out != ""


def test_the_tools_note_is_the_preparation_s_after_its_text_packed_or_plain(tmp_path: Path) -> None:
    """The note means printed (the host cannot see the admin shell unpack it): the preparation's
    and setup tools' lines note this host's tools, packed or plain; the clone's does not."""
    for words in (["setup", "--packed"], ["setup"], ["setup", "tools", "--packed"], ["setup", "clone", "--packed"]):
        (tmp_path / "activity.log").unlink(missing_ok=True)
        assert host_setup(tmp_path, clone_config(), words, ancestors=OVER_SSH).code == 0
        found = activity.setup_lines(activity.Settings(path=str(tmp_path / "activity.log"), verbose=False)) \
            if hasattr(activity, "Settings") else None
        logged = (tmp_path / "activity.log").read_text()
        assert (f"tools {surface.TOOLS_VERSION}" in logged) == (words[1:2] != ["clone"]), (words, logged)
        assert found is None or len(found) == 1


# --------------------------------------------------------------------------- setup tools: a form


def test_setup_tools_is_a_form_of_its_own_read_as_tools_only(tmp_path: Path) -> None:
    """A machine's alias of --tools-only until batch C, a form of dfr setup since (benchmark rank 7
    (a)): main's parser takes it, and its activity line is the tools' (F1), as the hidden
    --tools-only's still is (the blocks already pasted send that). Through Session Manager both
    words give the same bytes, the packed preparation, each with its ``tools N`` line."""
    words = {"tools": ["setup", "tools", runnable.PACKED], "tools-only": ["setup", runnable.TOOLS_ONLY, runnable.PACKED]}
    sent = {name: host_setup(tmp_path / name, clone_config(), typed, ancestors=OVER_SSH)
            for name, typed in words.items()}
    assert all(done.code == 0 and done.err == "" for done in sent.values())
    assert sent["tools"].out == sent["tools-only"].out
    assert gzip.decompress(base64.b64decode(sent["tools"].out)).decode().endswith("# dfr-end\n")
    for name in words:
        # The record's tools note, then what was said (activity's capture: "said: …").
        assert f" · tools {surface.TOOLS_VERSION} · " in (tmp_path / name / "activity.log").read_text().splitlines()[-1]
    args = parse_args([SERVICE_CONFIG, "setup", "tools", runnable.PACKED])
    assert (args.form, args.tools_only, args.packed, args.notice) == ("tools", False, True, None)
    older = parse_args([SERVICE_CONFIG, "setup", runnable.TOOLS_ONLY, runnable.PACKED])
    assert (older.form, older.tools_only, older.packed, older.notice) == ("prepare", True, True, None)
    assert runnable.TOOLS_WORDS == "setup tools"
    assert not [alias for alias in surface.ALIASES if alias.old == ("setup", "tools")]
    # The activity log keeps the words typed: the tools' form, no preparation (F1).
    assert activity._setup_form(f"setup tools {runnable.PACKED}") == activity.TOOLS_FORM
    assert activity._setup_form(f"setup {runnable.TOOLS_ONLY} {runnable.PACKED}") == activity.TOOLS_FORM
    assert activity._setup_form(f"setup {runnable.PACKED}") == "prepare"
    assert activity._setup_form(f"setup clone {runnable.PACKED}") == "clone"


@pytest.mark.parametrize("words", [["setup", "tools"], ["setup", runnable.TOOLS_ONLY]], ids=["tools", "tools-only"])
@pytest.mark.parametrize("config", [SERVICE_CONFIG, "/etc/dsql-fallback-replicator/rehearsal.yaml"],
                         ids=["service", "rehearsal"])
def test_setup_tools_typed_on_the_host_s_terminal_shows_the_tools_only_block(tmp_path: Path, words: list[str],
                                                                            config: str) -> None:
    """Typed in a terminal on the host (batch C, benchmark rank 7 (a), D11; the 2026-12-18
    redesign, G12-14): line 1 says what is shown and when it is needed, plain, the same for the
    service and a rehearsal; then next: and the tools-only block (``runnable.admin_shell_tools``),
    no More: line and no citation. Noted SHOWN_BLOCK and never ``tools N`` (a block was printed,
    not the tools); a rehearsal's block names its file. In a pipe: the preparation script, its
    line the tools'."""
    from dsql_fallback_replicator.cli import commands

    screen = host_setup(tmp_path, clone_config(), words, stdout_terminal=True, stdin="terminal", config=config)
    shown = output.plain(screen.out)
    block = runnable.admin_shell_tools(INSTANCE, REGION, None if config == SERVICE_CONFIG else config)
    lines = shown.splitlines()
    assert screen.code == 0 and lines[:4] == [
        "the tools for a new admin shell (another PC or person, or another Region)", "",
        "next: [admin shell] write the tools into ~/dfr-setup:",
        output.copy_marker(len(block), indent=2)], shown
    assert lines[4:] == [*(f"    {line}" for line in block), output.copy_marker(None, indent=2)], shown
    assert (commands.TOOLS_FOR, commands.TOOLS_INTO) == (lines[0], "write the tools into ~/dfr-setup")
    # The service's block is 28 lines (G12-14, with the wait's live line and the expired arm of the
    # 2026-12-19 retest, problems 18 and 22); a rehearsal's names the program and its file.
    assert len(block) == 28 if config == SERVICE_CONFIG else any(line.startswith("F=") for line in block)
    assert _block_between_markers(screen.out) == block
    assert "./dfr-run" not in shown and "More:" not in shown and "# dfr-end" not in shown
    assert "(getting started" not in shown and "setup tools prints" not in shown
    assert max(len(line) for line in shown.splitlines()) <= 76
    assert rendered_problems(shown, here="host", strict_width=True) == []
    logged = (tmp_path / "activity.log").read_text()
    assert activity.SHOWN_BLOCK in logged and "tools 5" not in logged
    assert activity.setup_lines(activity.Settings(path=str(tmp_path / "activity.log"), verbose=False)) == []
    piped = host_setup(tmp_path, clone_config(), words, ancestors=OVER_SSH, config=config)
    assert piped.out.endswith("# dfr-end\n")
    assert (tmp_path / "activity.log").read_text().splitlines()[-1].endswith(f"tools {surface.TOOLS_VERSION}")


@pytest.mark.parametrize("config", [None, "/etc/dsql-fallback-replicator/rehearsal.yaml"])
def test_the_tools_only_block_refuses_as_the_bootstrap_block_does(config: Optional[str]) -> None:
    """G12-14 and canonical 2: the tools-only block's W= form is the bootstrap block's, so a paste
    on the host and a fetch that brought nothing say the same refusals in both (one shared
    constant each: ``ON_THE_HOST``, ``NOTHING_CAME``). The tools alone create nothing: no
    ``aws dsql create-stream`` probe in the tools-only block."""
    tools = runnable.admin_shell_tools(INSTANCE, REGION, config)
    setup = runnable.admin_shell_setup(INSTANCE, REGION, "prepare", config)
    host = f'  W="{runnable.ON_THE_HOST}"'
    last = f'else echo "${{W:-{runnable.NOTHING_CAME}}}"; false; fi'
    for block in (tools, setup):
        assert block[1] == f"I={INSTANCE} R={REGION} W=" and host in block and block[-1] == last, block
    assert not any("create-stream" in line for line in tools)
    assert any("create-stream" in line for line in setup)


@pytest.mark.parametrize("into", ["pipe", "file"])
def test_setup_tools_read_by_a_person_on_the_host_is_no_tools_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                                      into: str) -> None:
    """Batch C's review, C-UX-8: ``dfr setup tools | less`` or ``> FILE`` typed on the host (a
    terminal on stdin): the preparation's text, as before, but its line is no tools written
    (``activity.READ_ON_THE_HOST``, which setup_lines skips), so dfr alone keeps offering the
    tools-only block to an admin shell whose tools are older. A machine's request (no terminal,
    or --packed) still notes ``tools N``."""
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "_into_a_file", lambda stream: into == "file")
    done = host_setup(tmp_path, clone_config(), ["setup", "tools"], stdin="terminal")
    assert done.code == 0 and done.out.endswith("# dfr-end\n")
    logged = (tmp_path / "activity.log").read_text()
    assert activity.READ_ON_THE_HOST in logged and "tools 5" not in logged, logged
    assert activity.setup_lines(activity.Settings(path=str(tmp_path / "activity.log"), verbose=False)) == []
    if into == "file":           # the hint: the tools-only block, which fetches them packed itself
        assert _block_between_markers(done.err) == runnable.admin_shell_tools(INSTANCE, REGION, None)
    for words in (["setup", "tools", runnable.PACKED], ["setup", "tools"]):
        (tmp_path / "activity.log").unlink()
        packed = runnable.PACKED in words
        assert host_setup(tmp_path, clone_config(), words, stdin="terminal" if packed else "pipe",
                          ancestors=OVER_SSH).code == 0
        # The record's tools note, then what was said, if anything (activity's capture: "said: …").
        assert re.search(rf" · tools {surface.TOOLS_VERSION}(?: · |$)", (tmp_path / "activity.log").read_text())


def test_tools_is_in_setup_s_help_and_packed_is_not() -> None:
    """S26: dfr setup --help lists what a person types: tools since batch C, not --packed nor the
    hidden --tools-only; a mistyped form is refused, with next: to setup's options, which list tools
    (the 2026-12-18 host screens: no list of choices in the error). No top-level offer names either:
    tools is a form of setup, not a command."""
    import contextlib
    import io

    from dsql_fallback_replicator.cli.main import main

    text = io.StringIO()
    with contextlib.redirect_stdout(text), pytest.raises(SystemExit):
        parse_args([SERVICE_CONFIG, "setup", "--help"])
    shown = " ".join(text.getvalue().split())
    assert runnable.PACKED not in shown and runnable.TOOLS_ONLY not in shown
    assert ("tools (the block that writes the admin shell's tools, dfr-fetch and dfr-run, into ~/dfr-setup: for a "
            "new admin shell)") in shown
    err = io.StringIO()
    with contextlib.redirect_stderr(err), pytest.raises(SystemExit) as stopped:
        main([SERVICE_CONFIG, "setup", "tool"])
    assert stopped.value.code == 2
    assert "invalid choice: 'tool'" in err.getvalue()
    assert err.getvalue().endswith("\n\nnext: [host] see its options:\n    dfr setup --help\n"), err.getvalue()
    for typed in ("tools", "tool", "toosl", "packed"):
        match = surface.closest(typed, surface.OFFERS)
        assert match is None or all("tools" not in offer.word and "packed" not in offer.word
                                    for offer in (*match.offers, *match.others)), typed


# --------------------------------------------------------------------------- the plain refusal


def _block_between_markers(text: str) -> list[str]:
    lines = output.plain(text).splitlines()
    start = next(i for i, line in enumerate(lines) if line.lstrip().startswith(output.COPY_FROM))
    end = next(i for i, line in enumerate(lines) if i > start and line.lstrip().startswith(output.COPY_TO))
    return [line.removeprefix("    ") for line in lines[start + 1:end]]


def test_a_plain_clone_too_long_for_older_tools_is_refused_with_the_tools_only_block(tmp_path: Path) -> None:
    """Through Session Manager (stdin a pipe, on EC2, the agent among the ancestors): exit 2,
    nothing on stdout, and on stderr the error, a why for a person, the tools-only block that
    writes this host's tools and, under then:, the clone's run line; no More: line (the agent was
    seen). The block is the configuration's: a rehearsal's F=."""
    done = host_setup(tmp_path, CFG, ["setup", "clone"], config=LONGER, role=LONG_ROLE)
    size = len(_plain(CFG, "clone", LONGER).encode())
    assert size > SSM_SAFE
    assert (done.code, done.out) == (2, "")
    lines = done.err.splitlines()
    assert " ".join(lines[:2]) == (f"error: the clone script is {size:,} bytes, too long to come unpacked through "
                                   f"Session Manager ({SSM_SAFE:,} at most)")
    assert " ".join(" ".join(lines[2:4]).split()) == ("why: what asked for it (the tools in ~/dfr-setup, or a block)"
                                                      " is older than this host: do not run a copy it fetched before")
    assert lines[4] == "" and " ".join(lines[5:7]) == f"next: [admin shell] {TOOLS_NOTE}:"
    assert _block_between_markers(done.err) == runnable.admin_shell_tools(INSTANCE, REGION, LONGER)
    flat = " ".join(done.err.split())
    assert ("then: [admin shell] create the clone with the new tools, not from a copy fetched before (getting "
            "started, Create the clone):") in flat
    assert runnable.run_command("clone", LONGER).text in flat.replace(" \\ ", " ")
    assert "More:" not in done.err and "\x1b" not in done.err
    assert len(done.err.encode()) < 8_000                       # StandardErrorContent's limit
    # The activity line: exit 2, no tools note; dfr alone's readers skip it.
    assert "exit 2" in (tmp_path / "activity.log").read_text() and "tools" not in (tmp_path / "activity.log").read_text()


def test_the_service_s_refusal_has_the_service_s_block(tmp_path: Path) -> None:
    """The refusal's tools-only block is the configuration's: the service's has no F= (P13), and
    pasted it writes the service's dfr-fetch. With the values at AWS's longest the service's
    preparation is past SSM_SAFE plain (WIRE_VALUES); within 76 columns, paste-safe."""
    cfg = _wire("aurora-mysql", "aurora", "secret")
    role = WIRE_VALUES["role"]
    assert len(setup_cmd.render_cli(cfg, SERVICE_CONFIG, role=role, instance_id=INSTANCE).encode()) > SSM_SAFE
    done = host_setup(tmp_path, cfg, ["setup", "tools"], role=role)
    assert (done.code, done.out) == (2, "")
    block = _block_between_markers(done.err)
    assert block == runnable.admin_shell_tools(INSTANCE, REGION) and not any(line.startswith("F=") for line in block)
    assert "then:" not in done.err and "More:" not in done.err
    assert max(len(line) for line in done.err.splitlines()) <= 76
    assert rendered_problems(done.err, here="admin shell", strict_width=True) == []


def test_the_canary_teardown_is_refused_to_older_clients_with_its_then_line(tmp_path: Path) -> None:
    """63 characters of canary schema (PostgreSQL's longest name) put a rehearsal's teardown in an
    unchecked canary state past SSM_SAFE: refused, the AWS part's then: line under the tools-only
    block, F= in it."""
    cfg = _with_schema(_large("aurora-mysql", "aurora", "secret"), "c" * 63)
    teardown = _teardown_record(cfg, canary="unchecked")
    assert len(setup_forms.render_teardown(cfg, LONG_PATH, record=teardown).encode()) > SSM_SAFE
    done = host_setup(tmp_path, cfg, ["setup", "teardown"], config=LONG_PATH, record=teardown)
    assert (done.code, done.out) == (2, "")
    assert _block_between_markers(done.err) == runnable.admin_shell_tools(INSTANCE, REGION, LONG_PATH)
    flat = " ".join(done.err.split())
    assert "then: [admin shell] delete the AWS resources with the new tools, not from a copy fetched before:" in flat
    assert rendered_problems(done.err, here="admin shell", strict_width=True) == []


def test_when_proc_cannot_tell_the_refusal_says_the_way_out(tmp_path: Path) -> None:
    """/proc unreadable (hidepid, P4): refused as before, with a More: line for a caller that is
    not Session Manager: the form's own command, from a terminal on the host (a rehearsal's with
    its file, since the wrapper takes only the service's)."""
    done = host_setup(tmp_path, CFG, ["setup"], role=LONG_ROLE, ancestors=None, config=LONG_PATH)
    assert (done.code, done.out) == (2, "")
    more = " ".join(done.err.split("More:", 1)[1].split())
    assert more == f"on the host, from a terminal: setup of {LONG_PATH}, into dfr-prepare-{Path(LONG_PATH).stem}.sh"
    assert rendered_problems(done.err, here="admin shell", strict_width=True) == []
    service = host_setup(tmp_path, _wire("aurora-mysql", "aurora", "secret"), ["setup", "tools"],
                         role=WIRE_VALUES["role"], ancestors=None)
    assert service.code == 2
    # The visible form, never the hidden --tools-only (batch C's review, C-UX-10).
    assert service.err.splitlines()[-1] == "More: on the host, from a terminal: dfr setup tools > dfr-prepare.sh"
    assert "--tools-only" not in service.err


def test_the_preparation_s_refusal_gives_the_bootstrap_block_and_setup_tools_the_tools_only_one(
        tmp_path: Path) -> None:
    """prepare: the bootstrap block under the preparation's note (it writes the new tools itself),
    no then:; the tools-only request (setup tools, --tools-only): the tools-only block alone."""
    prepare = host_setup(tmp_path, CFG, ["setup"], role=LONG_ROLE, config=LONG_PATH)
    assert len(_plain(CFG, "prepare", LONG_PATH).encode()) > SSM_SAFE
    assert prepare.code == 2 and prepare.out == ""
    assert f"next: [admin shell] {AWS_BLOCK_NOTE}:" in " ".join(prepare.err.split())
    assert _block_between_markers(prepare.err) == runnable.admin_shell_setup(INSTANCE, REGION, "prepare", LONG_PATH)
    assert "then:" not in prepare.err and "the preparation script is " in prepare.err
    for words in (["setup", "tools"], ["setup", runnable.TOOLS_ONLY]):
        tools = host_setup(tmp_path, CFG, words, role=LONG_ROLE, config=LONG_PATH)
        assert tools.code == 2 and tools.out == ""
        assert " ".join(tools.err.split()).count(f"next: [admin shell] {TOOLS_NOTE}:") == 1
        assert _block_between_markers(tools.err) == runnable.admin_shell_tools(INSTANCE, REGION, LONG_PATH)
        assert "then:" not in tools.err


@pytest.mark.parametrize("case", ["ssh", "off EC2", "a terminal", "stdin closed"])
def test_who_is_not_refused(tmp_path: Path, case: str) -> None:
    """A person on the host (a terminal), ssh host 'dfr setup clone' > clone.sh (no agent), and a
    machine off EC2 get the plain script at any length; a closed fd 0 (sys.stdin None) is no
    terminal, and no AttributeError."""
    kwargs: dict[str, object] = {"ssh": {"ancestors": OVER_SSH}, "off EC2": {"instance": None},
                                 "a terminal": {"stdin": "terminal"}, "stdin closed": {"stdin": None}}[case]
    config = LONGEST if case == "off EC2" else LONGER
    done = host_setup(tmp_path, CFG, ["setup", "clone"], config=config, role=LONG_ROLE, **kwargs)  # type: ignore[arg-type]
    if case == "stdin closed":
        assert (done.code, done.out) == (2, "") and "too long to come unpacked" in done.err
        return
    assert done.code == 0 and done.out.endswith("# dfr-end\n") and len(done.out.encode()) > SSM_SAFE, done.err


def test_a_plain_script_crosses_unpacked_only_within_the_margin(tmp_path: Path) -> None:
    """Every _large configuration, the 63-character canary schema included: what dfr setup FORM
    prints plain through Session Manager (all three faked) is SSM_SAFE bytes or less, or refused
    with exit 2 and an empty stdout: never more, to be cut (P3)."""
    seen = {"refused": 0, "plain": 0}
    for engine, platform, variant in MATRIX:
        for schema in ("dfr", "c" * 63):
            cfg = _with_schema(_large(engine, platform, variant), schema)
            for config in (SERVICE_CONFIG, LONG_PATH):
                for form in ("prepare", "clone", "stream", "teardown"):
                    words = ["setup"] if form == "prepare" else ["setup", form]
                    done = host_setup(tmp_path, cfg, words, config=config, role=LONG_ROLE,
                                      record=_teardown_record(cfg))
                    if done.code == 2:
                        assert done.out == "" and "too long to come unpacked" in done.err
                        seen["refused"] += 1
                    else:
                        assert done.code == 0 and len(done.out.encode()) <= SSM_SAFE, (form, config, done.err)
                        seen["plain"] += 1
    assert seen["refused"] and seen["plain"], seen


def test_the_refusal_is_built_from_the_screens_helpers_and_pastes() -> None:
    """Its why and then: notes are a person's: no tools number, no --packed (P5)."""
    from dsql_fallback_replicator.cli import commands

    for text in (commands.TOO_LONG_WHY, *commands._TOO_LONG_THEN.values()):
        assert "packed" not in text and not re.search(r"tools \d", text) and "not from a copy fetched before" in (
            text + " not from a copy fetched before")
    assert set(commands._TOO_LONG_THEN) == set(runnable.FETCH_FORMS) - {"prepare"}
