# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the packed transport's reclaimed bytes bought in the admin shell's bash (benchmark rank
15, its design's part 6), in its order, each run as the operator runs it (``./dfr-run NAME`` and
``./dfr-fetch FORM`` with a stub aws, in a pipe and in a pseudo-terminal) and each script's
helpers under the harness:

1. TERM=dumb: no color and no cursor movement (the live line's ``\\r\\e[K``, ask_word's
   ``\\e[A``), in dfr-run and in the scripts it runs.
2. An empty value with its note above it (or a fixed line, which the run line cannot change) is
   the script's cyan in dfr-run's values; red is a ``<placeholder>`` or an empty ``${NAME:-}``
   default without a note, which ``setup_cmd._variable`` no longer prints.
3. The verdict's fail words (``not done``, ``not ready``) bold red, painted after the wrap.
4. dfr-run's and dfr-fetch's own ``next:`` bold cyan, decided where each line is printed, for the
   fd it goes to (P9 of the design's review).
5. Copy markers around a block of 2 lines or more (the host's ``output.copy_marker``), dim.
6. Commands bold, line by line after their indent.
7. A leading ``then:`` bold cyan, and ``[host]`` after a label bold blue (the host's ``labelled``).

Throughout: color only on a terminal, never with NO_COLOR or TERM=dumb, in a pipe or in NAME.log
(dfr-run's sed); the text with its colors off is the plain text, byte for byte."""

from __future__ import annotations

import fcntl
import os
import pty
import re
import select
import shlex
import shutil
import signal
import struct
import subprocess
import termios
import time
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms
from dsql_fallback_replicator.runnable import SCRIPT_END, rebuild_after_stream_replaced_commands, run_command

from .runnable_checks import _COMMAND_START, ANSI, printed_problems, rendered_problems
from .setup_harness import DEFAULTS, PREPARE, SERVICE_CONFIG, bash_or_skip, clone_config, run_script
from .test_admin_shell_sections import (
    BOLD_CYAN,
    CLEAR,
    CYAN,
    ESCAPE,
    OFF_HOST_CLONE,
    RED,
    _colored,
    _expired_prepare,
    _stops_after_its_values,
    _terminal,
    _tools_5_view,
    blank_problems,
    sections,
    shown,
)
from .test_fetch_scripts import (
    LONGER,
    NEW_FORM,
    TOOLS4,
    _stub,
    clone_from_host,
    install,
    logged,
    no_such_form,
    ran_marker,
    shell_line,
    shell_or_skip,
    stub_first,
)
from .test_script_stops import CREATING, EXPIRED, _home, _prepare
from .test_setup_forms import CREATED, NAMES, ACCOUNT, into, listed, record, stream_script, teardown_script
from .test_setup_forms import run as run_form
from .test_setup_scripts import WAITED, _live, _probe, clone_script

BOLD_RED = "\x1b[1;31m"
OFF = "\x1b[m"


def _split(directory: Path, env: dict[str, str], words: Sequence[str], *,
           terminal: str = "stdout") -> tuple[str, str, int]:
    """``./dfr-run WORDS`` (or any program in ``words``) with one of its stdout and stderr a
    pseudo-terminal and the other a file (``2> err.log`` or ``> out.log``), stdin /dev/null: what
    the terminal got, what the file got, and the exit status (P9: each line painted for the fd it
    goes to)."""
    bash = bash_or_skip()
    leader, follower = os.openpty()
    got = bytearray()
    other = directory / "other.out"
    try:
        with other.open("w") as file:
            child = subprocess.Popen([bash, *words], cwd=directory, env=env, stdin=subprocess.DEVNULL,
                                     stdout=follower if terminal == "stdout" else file,
                                     stderr=file if terminal == "stdout" else follower)
            os.close(follower)
            follower = -1
            while True:
                if select.select([leader], [], [], 0.1)[0]:
                    try:
                        chunk = os.read(leader, 4096)
                    except OSError:                   # Linux: every follower closed
                        break
                    if not chunk:
                        break
                    got += chunk
                elif child.poll() is not None:
                    break
            status = child.wait(timeout=60)
    finally:
        os.close(leader)
        if follower >= 0:
            os.close(follower)
    return got.decode(errors="replace").replace("\r\n", "\n"), other.read_text(), status


def _ended(log: str, code: int) -> str:
    """A script that asks itself: its log without dfr-run's last line, which says when it ended and
    its exit status ``code`` (G05-clone-ready), checked."""
    rest, _, last = log.rstrip("\n").rpartition("\n")
    assert re.fullmatch(rf"# ended \d{{4}}-\d\d-\d\d \d\d:\d\d UTC, exit {code}", last), last
    return rest + "\n"


# --------------------------------------------------------------------------- 1. TERM=dumb


def test_term_dumb_keeps_every_escape_off_the_terminal_and_the_log(tmp_path: Path) -> None:
    """A dumb terminal (an editor's shell, a serial console) gets no color from dfr-run's values
    and none from the script, which dfr-run then runs without DFR_COLOR; the script moves no cursor
    either (its live line's clearing, say's ``live ""``): no escape at all, on the screen and in the
    log, and the same lines as on a terminal with its colors off (G04: the preview, then the stop's
    end; the steps are in the log)."""
    directory, screen, status = _expired_prepare(tmp_path, {"TERM": "dumb"})
    assert status == 1, screen
    assert ESCAPE not in screen and "\r" not in screen.replace("\r\n", "\n"), screen
    text = shown(screen)
    log = _ended(logged(directory / "prepare.log"), 1)
    assert ESCAPE not in log
    end = "stopped at the Kinesis stream: this shell's AWS credentials expired\n"
    assert text.startswith("would create in ") and end in text and log.endswith(text.split(end, 1)[1])
    assert text.splitlines()[-1] == "details: ~/dfr-setup/prepare.log"
    _, colored, _ = _expired_prepare(tmp_path / "colored")
    assert shown(colored) == text                                # the same lines on a color terminal
    assert ESCAPE in colored


def test_term_dumb_shows_no_live_line_during_a_wait(tmp_path: Path) -> None:
    """The live line (``\\r\\e[K``, then ``  ◌ …`` every second) needs a cursor: a dumb terminal on
    fd 4 gets nothing during a wait, and the steps come as without a terminal."""
    done, terminal = _live(tmp_path, WAITED, env={"TERM": "dumb"})
    assert done.returncode == 0, done.stdout
    assert terminal == "" and "◌" not in done.stdout and "\r" not in done.stdout
    assert [re.sub(r" \(.*\)$", "", line) for line in done.stdout.splitlines()] == [
        "  ✓ the CDC stream is ACTIVE", "  · a note is no step", "  ✓ the next step", "  ✓ a quick one"]
    (tmp_path / "lively").mkdir()
    lively, seen = _live(tmp_path / "lively", WAITED)
    assert "\r\x1b[K" in seen and lively.returncode == 0             # the same wait on a terminal


def test_term_dumb_ends_the_teardown_s_question_without_a_cursor_up(tmp_path: Path) -> None:
    """ask_word takes the terminal's echo of Enter back with a cursor up (``\\e[A``) on a terminal;
    a dumb one cannot move it, so no cursor up: on the screen the question with its answer, the
    cancel right under it (G11-08, as on other terminals and in the log), next:, without an
    escape."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    directory, env = _home(tmp_path, "dfr-teardown.sh", script, [*ACCOUNT, *DEFAULTS])
    question = "Type teardown to delete them (Enter cancels): "
    screen, status = _terminal(directory, {**env, "TERM": "dumb"}, ["teardown", "--local"], answer=b"no\n",
                               after=question)
    assert status == 0, screen
    assert ESCAPE not in screen, screen
    text = shown(screen)
    cancel = 'cancelled: nothing changed (got "no", not teardown)'
    end = [[question + "no", cancel], ["next: [admin shell] to go ahead after all, run it again:",
                                       "    cd ~/dfr-setup && ./dfr-run teardown"]]
    assert sections(text.split("would delete 7 in ", 1)[1])[-2:] == end, text
    assert blank_problems(text) == [] and printed_problems(text) == []
    log = _ended((directory / "teardown.log").read_text(), 0)
    assert ESCAPE not in log and sections(log)[-2:] == end, log


@pytest.mark.parametrize("refused", [False, True], ids=["blocks", "verdict"])
def test_older_tools_on_a_dumb_terminal_run_a_script_that_paints_nothing(tmp_path: Path, refused: bool) -> None:
    """Tools 4's dfr-run never checks TERM: on a dumb terminal it paints its own values heading and
    passes DFR_COLOR=1 (writing the tools again ends that). The script clears DFR_COLOR there itself
    (the review of the packed transport, F1): from dfr-run's running line on, the stream's blocks,
    bold commands and next: (or its ✗ and its ``not ready``) reach the dumb terminal without an
    escape, the log's lines; on a color terminal the same old tools still get them painted."""
    arms = [f'*"dsql create-stream"*) echo "{EXPIRED}" >&2; exit 254;;'] if refused else []
    running = "dfr-run: running dfr-stream.sh (logged to ~/dfr-setup/stream.log)\n\n"
    runs = {}
    for term in ("dumb", "xterm-256color"):
        directory, base = _home(tmp_path / term, "dfr-stream.sh", stream_script(),
                                [*arms, *STREAM_FAILED, *DEFAULTS])
        shutil.copy(TOOLS4 / "dfr-run", directory / "dfr-run")
        screen, status = _terminal(directory, {**base, "TERM": term}, ["stream", "--yes", "--local"])
        assert status == (1 if refused else 0), screen
        head, ran = screen.replace("\r\n", "\n").split(running, 1)
        runs[term] = head, ran, (directory / "stream.log").read_text()
    head, ran, log = runs["dumb"]
    assert ESCAPE in head                                 # tools 4's own heading: theirs, not the script's
    assert ESCAPE not in ran and ran == log, ran
    painted = f"{BOLD_RED}stopped at the CDC stream:{OFF}" if refused else f"{BOLD_CYAN}next:{OFF}"
    if refused:
        # The 2026-12-18 end: the stop's line, then next: last.
        assert "  ✗ " in log and "\nstopped at the CDC stream: this shell's AWS credentials expired\n" in log, log
        assert log.splitlines()[-1] == "    cd ~/dfr-setup && ./dfr-run stream", log
    else:
        assert _blocks(log) and "\nnext: " in log, log
    _, colored, colored_log = runs["xterm-256color"]
    assert colored_log == log and shown(colored) == log
    assert painted in colored, colored


# --------------------------------------------------------------------------- 2. an expected empty value


def _stand_in(values: Sequence[str]) -> str:
    """A form's script that is only its values (from REGION= on, as dfr-run's view reads them),
    then says it ran and stops, whole (its last line)."""
    return "\n".join(["#!/usr/bin/env bash", "# dfr-stream.sh: a stand-in with values", 'REGION="${REGION:-eu-west-1}"',
                      *values, "exec 3>&2", "echo RAN; exit 0", SCRIPT_END]) + "\n"


def _value_colors(tmp_path: Path, script: str, name: str = "stream",
                  env: Optional[dict[str, str]] = None) -> tuple[dict[str, str], str]:
    """dfr-run NAME --local in a terminal, to its question (no typed): each NAME= line's escape
    before its value (``_colored``), and the screen."""
    directory, base = _home(tmp_path, f"dfr-{name}.sh", script, [])
    screen, status = _terminal(directory, {**base, **(env or {})}, [name, "--local"], answer=b"no\n",
                               after=f"Type yes to run dfr-{name}.sh: ")
    assert status == 0, screen
    return _colored(screen), screen


def test_an_empty_value_with_its_note_is_the_script_s_and_one_without_is_red(tmp_path: Path) -> None:
    """Red says "still to fill": a <placeholder> (with a note too, and when set by you), or an empty
    ${NAME:-} default with no note above it. An empty default whose note says what empty means is
    the script's, cyan, and so is an empty fixed line, which the run line cannot change."""
    script = _stand_in([
        'BARE="${BARE:-}"',
        "# empty: the newest one's", 'NOTED="${NOTED:-}"',
        'HOLE="${HOLE:-<to-fill>}"',
        "# the one to fill", 'NOTED_HOLE="${NOTED_HOLE:-<to-fill>}"',
        'MINE="${MINE:-<to-fill>}"',
        "FIXED=''",
        'FULL="${FULL:-a-value}"'])
    colors, screen = _value_colors(tmp_path, script, env={"MINE": "<still>"})
    assert colors == {"REGION": CYAN, "BARE": RED, "NOTED": CYAN, "HOLE": RED, "NOTED_HOLE": RED, "MINE": RED,
                      "FIXED": CYAN, "FULL": CYAN}, screen
    raw = screen.replace("\r\n", "\n")
    assert f"\n  # empty: the newest one's\n  NOTED={CYAN}''{OFF}\n" in raw
    assert f"\n  MINE={RED}'<still>'{OFF}   (set by you)\n" in raw


def test_the_scripts_empty_values_are_the_script_s_on_the_screen(tmp_path: Path) -> None:
    """The scripts' empty values each have their note: the stream's CDC_ROLE and DELETE_FAILED,
    and the CDC_STREAM of a teardown before the clone (its record names no CDC stream), cyan;
    the clone's placeholders printed off the host stay red (tools 5's view: its own has them in
    clone.log); NAME.log has no escape."""
    stream, _ = _value_colors(tmp_path / "stream", _stops_after_its_values(stream_script()))
    assert stream["CDC_ROLE"] == stream["DELETE_FAILED"] == CYAN, stream
    before = teardown_script(final_reports={}, canary=None, cdc_stream_id=None)
    # As tools 5's view showed it: its own has its values in teardown.log (G11).
    directory, env = _home(tmp_path / "teardown", "dfr-teardown.sh",
                           _stops_after_its_values(_tools_5_view(before)), [])
    screen, status = _terminal(directory, env, ["teardown", "--local"])
    assert status == 0, screen
    assert _colored(screen)["CDC_STREAM"] == CYAN and "  CDC_STREAM=''" in shown(screen).splitlines()
    assert ESCAPE not in (directory / "teardown.log").read_text()
    clone, _ = _value_colors(tmp_path / "clone", _stops_after_its_values(_tools_5_view(OFF_HOST_CLONE())), "clone")
    assert clone["HOST_INSTANCE"] == clone["HOST_GROUPS"] == clone["REPLICATOR_ROLE"] == RED, clone


def test_an_empty_value_without_its_note_is_refused_when_the_script_is_made() -> None:
    """Every empty default stays explained (ADM-14): _variable refuses one without a note, so red
    never stands for a value the script expects empty."""
    with pytest.raises(ValueError, match="needs a note"):
        setup_cmd._variable("CDC_ROLE", "")
    assert setup_cmd._variable("CDC_ROLE", "", "empty: the newest one's") == [
        "# empty: the newest one's", 'CDC_ROLE="${CDC_ROLE:-}"']
    assert setup_cmd._variable("REGION", "eu-west-1") == ['REGION="${REGION:-eu-west-1}"']


# --------------------------------------------------------------------------- 3. the verdict's fail words


VERDICTS = [("preparation not done", "prepare", "not done"), ("clone not ready", "clone", "not ready"),
            ("CDC stream not ready", "stream", "not ready"), ("teardown not done", "teardown", "not done")]


@pytest.mark.parametrize("verdict, name, words", VERDICTS)
def test_the_verdict_s_fail_words_are_bold_red_after_the_wrap(tmp_path: Path, verdict: str, name: str,
                                                               words: str) -> None:
    """end's line 1 paints its lead, up to its first colon, bold red (1;31, V2-02; conventions
    §1) once the line is wrapped: a long place where it stopped wraps as the plain text does, and
    the lead is painted on each of its lines, after the indent; the cause stays plain. Without
    DFR_COLOR no escape at all. Every form's: their verdicts (``VERDICTS``, before the 2026-12-18
    end) are gone, and its run line runs the form again."""
    del words
    at = "while the clone's instance ecommerce-production-fallback-1 was\x1fcreating, for a long while"
    body = f'{setup_cmd._trap(verdict, name, SERVICE_CONFIG)}\nWHERE="{at}"; false\n'
    plain = run_script(_probe(body), tmp_path / "plain", defaults=(), name="probe.sh")
    colored = run_script(_probe(body), tmp_path / "colored", defaults=(), name="probe.sh", env={"DFR_COLOR": "1"})
    assert plain.code == colored.code == 1 and ESCAPE not in plain.err, plain.err
    assert ANSI.sub("", colored.err) == plain.err and printed_problems(plain.err) == []
    lines = colored.err.splitlines()
    assert lines[1:3] == [f"{BOLD_RED}stopped while the clone's instance ecommerce-production-fallback-1{OFF}",
                          f"  {BOLD_RED}was creating, for a long while:{OFF} a step failed"], lines
    assert colored.err.count(BOLD_RED) == 2 and verdict not in plain.err
    assert plain.err.splitlines()[-1] == f"    cd ~/dfr-setup && ./dfr-run {name}"


def test_a_failed_run_paints_its_verdict_s_words_on_the_terminal_only(tmp_path: Path) -> None:
    """Through dfr-run in a terminal: the stop's lead ``stopped at the Kinesis stream:`` bold red
    (G04-prepare-failed); the log and a terminal with NO_COLOR or TERM=dumb get it plain."""
    directory, screen, status = _expired_prepare(tmp_path)
    assert status == 1, screen
    raw = screen.replace("\r\n", "\n").replace(CLEAR, "")            # the live line's clearing
    stop = "stopped at the Kinesis stream: this shell's AWS credentials expired"
    assert f"{BOLD_RED}stopped at the Kinesis stream:{OFF} this shell's AWS credentials expired\n" in raw, raw[-400:]
    log = (directory / "prepare.log").read_text()
    assert f"\n\n{stop}\n" in log and ESCAPE not in log
    for n, env in enumerate(({"NO_COLOR": "1"}, {"TERM": "dumb"})):
        _, quiet, code = _expired_prepare(tmp_path / f"quiet{n}", env)
        # No color (NO_COLOR: the live line's clearing stays, it moves the cursor; TERM=dumb: none).
        assert code == 1 and ANSI.search(quiet) is None and (ESCAPE not in quiet or "NO_COLOR" in env), quiet
        assert stop in shown(quiet).splitlines() and shown(quiet).splitlines()[-1] == "details: ~/dfr-setup/prepare.log"


def test_a_ctrl_c_s_verdict_paints_its_words_too(tmp_path: Path) -> None:
    """The Ctrl-C stop (``stopped (Ctrl-C)``) is end's line 1, painted bold, not red: the person
    stopped it, nothing failed (conventions §1); the log is plain."""
    directory, env = _home(tmp_path, "dfr-prepare.sh", _prepare(), [CREATING, *PREPARE, *DEFAULTS])
    screen, status = _terminal(directory, env, ["prepare", "--yes", "--local"],
                               stop_at="◌ creating the Kinesis stream (0 of 5 done), ")
    assert status == 130, screen
    raw = screen.replace("\r\n", "\n").replace(CLEAR, "")
    assert f"{BOLD}stopped (Ctrl-C) at the Kinesis stream{OFF}\n  done   nothing yet" in raw, raw[-400:]
    assert BOLD_RED not in raw
    log = (directory / "prepare.log").read_text()
    assert ESCAPE not in log and "\n\nstopped (Ctrl-C) at the Kinesis stream\n  done   nothing yet" in log


# --------------------------------------------------------------------------- 4. the tools' own next:


def _admin_shell(tmp_path: Path, script: str, arms: Sequence[str] = (),
                 config: Optional[str] = None) -> tuple[Path, dict[str, str]]:
    """~/dfr-setup with this host's tools (for ``config``), a stub aws whose host prints
    ``script``, and the environment of a shell whose aws is that stub (checked: never a real one)."""
    home = install(tmp_path, config)
    (tmp_path / "host-out").write_text(script)
    stub = _stub(tmp_path, arms)
    env = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
           "TERM": "xterm-256color"}
    stub_first(stub, env)
    return home / "dfr-setup", env


def test_dfr_run_s_next_is_bold_cyan_for_the_terminal_it_is_printed_on(tmp_path: Path) -> None:
    """dfr-run's dry run (no terminal on stdin) with its stdout a terminal: its next: bold cyan, the
    rest of the line plain, and its values colored; with only its stderr a terminal (``> out.log``)
    the same screen in the file has no escape at all: each line is painted for its own fd (P9). The
    terminal on stderr gets only the live line of dfr-fetch's wait for the host, taken away."""
    directory, env = _admin_shell(tmp_path, ran_marker(clone_from_host()))
    screen, err, status = _split(directory, env, ["./dfr-run", "clone"])
    assert status == 2 and err == "", err
    assert f"\n{BOLD_CYAN}next:{OFF} run dfr-clone.sh, confirmed:\n" in screen, screen
    assert f"  HOST_INSTANCE={CYAN}" in screen
    out, file, status = _split(directory, env, ["./dfr-run", "clone"], terminal="stderr")
    assert status == 2 and out.startswith(CLEAR) and shown(out) == "" and ESCAPE not in file, file
    assert "\nnext: run dfr-clone.sh, confirmed:\n" in file and ANSI.sub("", screen) == file


@pytest.mark.parametrize("env", [{"NO_COLOR": "1"}, {"TERM": "dumb"}])
def test_dfr_run_s_next_is_plain_with_no_color_or_a_dumb_terminal(tmp_path: Path, env: dict[str, str]) -> None:
    directory, base = _admin_shell(tmp_path, ran_marker(clone_from_host()))
    screen, err, status = _split(directory, {**base, **env}, ["./dfr-run", "clone"])
    assert status == 2 and err == "" and ESCAPE not in screen, screen
    assert "\nnext: run dfr-clone.sh, confirmed:\n" in screen


def test_dfr_fetch_s_next_is_painted_only_where_its_fd_is_a_terminal(tmp_path: Path) -> None:
    """dfr-fetch's next: and then: on stdout (the script came whole) bold cyan on a terminal; a
    refused call's next: goes to stderr, painted when stderr is the terminal, and never in
    ``2> err.log`` while stdout is one (P9): the terminal shows the file's lines once the live line
    of the wait for the host is taken away."""
    directory, env = _admin_shell(tmp_path, clone_from_host())
    screen, err, status = _split(directory, env, ["./dfr-fetch", "clone"])
    assert status == 0 and err == "", err
    assert f"\n{BOLD_CYAN}next:{OFF} read it:\n" in screen, screen
    assert f"\n{BOLD_CYAN}then:{OFF} run that copy:\n" in screen, screen
    refused = [f'"ssm send-command"*) echo "{EXPIRED}" >&2; exit 254;;']
    directory, env = _admin_shell(tmp_path / "refused", clone_from_host(), refused)
    out, err_log, status = _split(directory, env, ["./dfr-fetch", "clone"])
    assert status == 3 and out == "" and ESCAPE not in err_log, err_log
    renew = "renew this shell's AWS credentials, then run it again:"
    assert f"\nnext: [admin shell] {renew}\n" in err_log
    out_log_screen, out_log, status = _split(directory, env, ["./dfr-fetch", "clone"], terminal="stderr")
    assert status == 3 and out_log == ""
    assert f"{BOLD_RED}refused:{OFF} this shell's AWS credentials expired\n" in out_log_screen
    assert f"\n{BOLD_CYAN}next:{OFF} {BOLD_BLUE}[admin shell]{OFF} {renew}\n" in out_log_screen
    assert out_log_screen.startswith(CLEAR) and shown(out_log_screen) == err_log


def test_the_tools_say_paints_only_a_leading_next_or_then(tmp_path: Path) -> None:
    """The tools' say: a next: or then: after the blank lines its text starts with, folded as the
    plain text; either inside a line, or a line that only starts with the word, stays plain."""
    bash = bash_or_skip()
    body = "\n".join([setup_cmd._PAINT, *setup_cmd._SAY,
                      "say $'\\n'\"next: a note long enough to fold at the edge of the terminal, then run that"
                      " copy:\"",
                      'say "then: run that copy:"; say "a line that says next: or then: inside it"',
                      'say "nextstep: no label"; say "thence: none"; say "next:"; say "then:"'])
    (tmp_path / "say.sh").write_text(f"set -euo pipefail\n{body}\n")
    plain = subprocess.run([bash, "say.sh"], cwd=tmp_path, capture_output=True, text=True, timeout=30, check=True)
    screen, _, status = _split(tmp_path, {**os.environ, "TERM": "xterm-256color"}, ["say.sh"])
    assert status == 0 and ESCAPE not in plain.stdout
    lines = screen.splitlines()
    assert lines[0] == "" and lines[1].startswith(f"{BOLD_CYAN}next:{OFF} a note long enough to fold ")
    assert ESCAPE not in lines[2] and lines[3:] == [
        f"{BOLD_CYAN}then:{OFF} run that copy:", "a line that says next: or then: inside it", "nextstep: no label",
        "thence: none", f"{BOLD_CYAN}next:{OFF}", f"{BOLD_CYAN}then:{OFF}"]
    assert ANSI.sub("", screen) == plain.stdout and len(plain.stdout.splitlines()) == 9
    assert max(map(len, plain.stdout.splitlines())) <= 76


# --------------------------------------------------------------------------- 5. copy markers


DIM = "\x1b[2m"
STREAM_FAILED = [listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")), into("old1"), CREATED[0],
                 "*\"dsql get-stream\"*\"--query status\"*) echo ACTIVE;;"]


def _blocks(text: str) -> list[list[str]]:
    """Each copy block of ``text`` (its colors off, the live line's clearing too): the lines
    between a ``-- copy from here`` marker and the ``-- to here`` after it, each marker checked to
    be the host's (``output.copy_marker``) for the block's count, around 2 lines or more."""
    lines = shown(text).splitlines()
    found: list[list[str]] = []
    number = 0
    while number < len(lines):
        if not output.is_copy_marker(lines[number]):
            number += 1
            continue
        end = lines.index(output.copy_marker(None, indent=2), number + 1)
        block = lines[number + 1:end]
        assert lines[number] == output.copy_marker(len(block), indent=2) and len(block) >= 2, lines[number:end + 1]
        assert not any(output.is_copy_marker(line) for line in block), block
        found.append(block)
        number = end + 1
    return found


def _command(line: str) -> bool:
    return line.startswith("    ") and line[4:5] != " " and bool(_COMMAND_START.match(line[4:]))


def _unmarked(text: str) -> list[list[str]]:
    """The commands to copy outside copy markers that take 2 lines or more: a command at indent 4,
    the lines it goes on at after a `` \\``, and the commands right under it (R-A: such a block
    has markers; one line has none)."""
    lines = shown(text).splitlines()
    found: list[list[str]] = []
    inside = False
    number = 0
    while number < len(lines):
        line = lines[number]
        if output.is_copy_marker(line):
            inside = line != output.copy_marker(None, indent=2)
            number += 1
            continue
        if inside or not _command(line):
            number += 1
            continue
        run = [line]
        number += 1
        while number < len(lines) and (run[-1].endswith(" \\") or _command(lines[number])):
            run.append(lines[number])
            number += 1
        if len(run) > 1:
            found.append(run)
    return found


def _bash_lines(tmp_path: Path, body: str, env: Optional[dict[str, str]] = None) -> str:
    done = subprocess.run([bash_or_skip(), "-c", body], cwd=tmp_path, capture_output=True, text=True, timeout=30,
                          env={**os.environ, **(env or {})})
    assert done.returncode == 0, done.stderr
    return done.stdout


@pytest.mark.parametrize("count", [2, 3, 9, 10, 23, 99])
def test_the_bash_markers_are_the_host_s_for_every_count(tmp_path: Path, count: int) -> None:
    """The scripts' mark and the tools' mark print the host's output.copy_marker text, its dashes to
    column 76, for a count of 1 digit or 2; dim (``\\e[2m`` after the indent) only with the
    script's DFR_COLOR, or the tool's terminal."""
    plain = [output.copy_marker(count, indent=2), output.copy_marker(None, indent=2)]
    marks = f"mark {count}; mark"
    script = "\n".join(setup_cmd._helper_lines())
    assert _bash_lines(tmp_path, f"{script}\n{marks}").splitlines() == plain
    colored = _bash_lines(tmp_path, f"{script}\n{marks}", {"DFR_COLOR": "1"}).splitlines()
    assert colored == [f"  {DIM}{line[2:]}{OFF}" for line in plain]
    tools = "\n".join([setup_cmd._PAINT, *setup_cmd._CMD, marks])
    assert _bash_lines(tmp_path, tools).splitlines() == plain              # stdout a pipe
    (tmp_path / "marks.sh").write_text(tools + "\n")
    screen, _, status = _split(tmp_path, {**os.environ, "TERM": "xterm-256color"}, ["marks.sh"])
    assert status == 0 and screen.splitlines() == colored
    for env in ({"NO_COLOR": "1"}, {"TERM": "dumb"}):
        quiet, _, _ = _split(tmp_path, {**os.environ, "TERM": "xterm-256color", **env}, ["marks.sh"])
        assert quiet.splitlines() == plain


def test_blk_frames_a_block_of_2_lines_or_more_and_leaves_1_line_alone(tmp_path: Path) -> None:
    """blk counts the lines cmd printed (a wrapped command's, or several commands'): 1 line has no
    markers, as the host's copy_block."""
    long = "aws iam list-attached-role-policies --role-name dfr-dsql-cdc-c3611d53 --region ap-northeast-2"
    body = "\n".join([*setup_cmd._helper_lines(), setup_cmd._blk("dfr start"), setup_cmd._blk(long),
                      setup_cmd._blk("dfr status", "dfr start"), 'blk "$(cmd dfr start)" >&2'])
    done = subprocess.run([bash_or_skip(), "-c", body], cwd=tmp_path, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0 and done.stderr == "    dfr start\n", done.stderr
    wrapped = [f"    {long.rsplit(' --region', 1)[0]} \\", "      --region ap-northeast-2"]
    assert done.stdout.splitlines() == [
        "    dfr start",
        output.copy_marker(2, indent=2), *wrapped, output.copy_marker(None, indent=2),
        output.copy_marker(2, indent=2), "    dfr status", "    dfr start", output.copy_marker(None, indent=2)]
    assert output.copy_block(["    dfr start"]) == ["    dfr start"]
    # dfr start asks: a block with a line after it is refused where the script is made (the
    # asking-last rule), and _steps cuts such a run of commands into blocks instead.
    with pytest.raises(ValueError, match="'dfr start' asks"):
        setup_cmd._blk("dfr start", "dfr status")
    assert output.copy_block(wrapped) == done.stdout.splitlines()[1:5]


def _stream_through_dfr_run(tmp_path: Path, env: Optional[dict[str, str]] = None) -> tuple[Path, str]:
    """``./dfr-run stream --yes --local`` in a terminal, an old stream FAILED: its delete command (2
    lines) is a block; the rebuild after the new stream is 3 commands, each of which asks, so each is
    a block of its own (one line: no markers) under ``then: [host] <what it does>:``."""
    directory, base = _home(tmp_path, "dfr-stream.sh", stream_script(), [*STREAM_FAILED, *DEFAULTS])
    screen, status = _terminal(directory, {**base, **(env or {})}, ["stream", "--yes", "--local"])
    assert status == 0, screen
    return directory, screen


def _rebuild(text: str) -> list[str]:
    """The rebuild's commands as the stream prints them: after its next: [host] note, each
    command a block of one line, the next under its own ``then: [host] <what it does>:`` (each
    asks)."""
    lines = text.splitlines()
    start = next(n for n, line in enumerate(lines) if line.startswith("next: [host] "))
    start += next(n for n, line in enumerate(lines[start:]) if line.endswith(":")) + 1
    found = []
    while start < len(lines) and lines[start].startswith("    "):
        found.append(lines[start])
        start += 1
        if start < len(lines) and lines[start].startswith("then: [host] ") and lines[start].endswith(":"):
            start += 1
    return found


def test_a_script_s_blocks_are_dim_on_the_terminal_and_the_same_lines_in_the_log(tmp_path: Path) -> None:
    """Through dfr-run in a terminal the markers are dim, and the lines between them are the log's
    byte for byte (the colors off); NAME.log has no escape; with NO_COLOR or TERM=dumb the screen
    has no color and the same blocks. Every block of 2 lines or more has its markers."""
    directory, screen = _stream_through_dfr_run(tmp_path)
    raw = screen.replace("\r\n", "\n")
    assert f"\n  {DIM}{output.copy_marker(2, indent=2)[2:]}{OFF}\n" in raw
    log = (directory / "stream.log").read_text()
    assert ESCAPE not in log
    assert _blocks(log) == _blocks(screen) == [
        ["    aws dsql delete-stream --cluster-identifier exampleclusterid0123456789 \\",
         "      --stream-identifier old1 --region ap-northeast-2"]]
    rebuild = [f"    {command.text}" for command in rebuild_after_stream_replaced_commands()]
    assert _rebuild(log) == _rebuild(shown(screen)) == rebuild
    assert _unmarked(log) == [] and printed_problems(log) == []
    for n, env in enumerate(({"NO_COLOR": "1"}, {"TERM": "dumb"})):
        _, quiet = _stream_through_dfr_run(tmp_path / f"quiet{n}", env)
        assert ANSI.search(quiet) is None and _blocks(quiet) == _blocks(log), quiet


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_a_block_copied_from_the_terminal_runs_as_printed_in_bash_and_zsh(tmp_path: Path, shell_name: str) -> None:
    """What a person copies between the markers of the colored screen (the lines, as the terminal
    shows them) pasted into bash or zsh runs each command as printed, the wrapped one whole; the
    markers themselves are not part of it."""
    shell = shell_or_skip(shell_name)
    _, screen = _stream_through_dfr_run(tmp_path)
    recorder = tmp_path / "recorder"
    recorder.mkdir()
    for name in ("aws", "dfr"):
        (recorder / name).write_text(f'#!/bin/sh\necho "{name} $*" >> {tmp_path}/pasted\n')
        (recorder / name).chmod(0o755)
    (delete,) = _blocks(screen)
    for block in (delete, *([line] for line in _rebuild(shown(screen)))):
        done = subprocess.run([shell, "-s"], input="".join(f"{line}\n" for line in block), cwd=tmp_path,
                              capture_output=True, text=True, timeout=30,
                              env={**os.environ, "PATH": f"{recorder}{os.pathsep}{os.environ['PATH']}"})
        assert done.returncode == 0 and done.stderr == "", done.stderr
    assert (tmp_path / "pasted").read_text().splitlines() == [
        "aws dsql delete-stream --cluster-identifier exampleclusterid0123456789 --stream-identifier old1 --region "
        "ap-northeast-2", *(command.text for command in rebuild_after_stream_replaced_commands())]


def _forms_screens(tmp_path: Path) -> dict[str, str]:
    """The screens with blocks: the clone with its host offline (its reach check and its
    configuration's commands), the teardown with a role still attached, the preparation with a
    placeholder left (its wrapped run line), the stream with a FAILED old stream."""
    clone = run_script(clone_script(), tmp_path / "clone", ["*describe-instance-information*) echo ConnectionLost;;"])
    conflict = (f"*\"iam delete-role --role-name {NAMES.cdc_role}\"*) echo 'An error occurred (DeleteConflict) when "
                "calling the DeleteRole operation: Cannot delete entity, must detach all policies first.' >&2; "
                "exit 254;;")
    teardown = run_form(teardown_script(), tmp_path / "teardown", [conflict, *ACCOUNT], env={"TEARDOWN": "yes"})
    prepared = run_script(setup_cmd.render_cli(clone_config(), SERVICE_CONFIG), tmp_path / "prepare",
                          name="dfr-prepare.sh")
    stream = run_form(stream_script(), tmp_path / "stream", STREAM_FAILED, name="dfr-stream.sh")
    return {"clone": clone.out + clone.err, "teardown": teardown.out + teardown.err,
            "prepare": prepared.out + prepared.err, "stream": stream.out + stream.err}


def test_every_block_of_2_lines_or_more_in_the_scripts_has_the_host_s_markers(tmp_path: Path) -> None:
    """The blocks the scripts print: the clone's need items (its reach check, its configuration,
    then dfr start apart), the teardown's clone kept (its deletion protection's command) and its
    commands for a role (the two listings, then the delete apart, once the person detached what
    they show), end's wrapped run line, the stream's delete and rebuild; each between the host's
    markers, none left without them, each pastes."""
    screens = _forms_screens(tmp_path)
    firsts = {name: [block[0].strip() for block in _blocks(text)] for name, text in screens.items()}
    assert firsts == {
        "clone": ["timeout 5 bash -c \\", "dfr config set --by setup-clone \\"],
        "teardown": ["aws rds modify-db-cluster --db-cluster-identifier app-fallback \\",
                     f"aws iam list-attached-role-policies --role-name {NAMES.cdc_role} \\",
                     f"aws iam delete-role --role-name {NAMES.cdc_role} --region \\"],
        "prepare": ["cd ~/dfr-setup && REPLICATOR_ROLE='<replicator-instance-role>' \\"],
        "stream": ["aws dsql delete-stream --cluster-identifier exampleclusterid0123456789 \\"]}
    # The configuration's config set asks, so it ends its block: dfr start follows under then: (the
    # asking-last rule); the role's delete waits for the person who detached what the two
    # listings show, so it is a block of its own under then: (HUMAN-STEP-INSIDE-BLOCK).
    clone = shown(screens["clone"]).splitlines()
    assert clone[-2:] == ["     then: [host] start replication:", "    dfr start"], clone
    assert clone[-3] == output.copy_marker(None, indent=2) and len(_blocks(screens["teardown"])[1]) == 4
    role = shown(screens["teardown"]).splitlines()
    assert "     then: once nothing is attached, delete the role:" in role, role
    for name, text in screens.items():
        assert _unmarked(text) == [], name
        # The preparation's run line has its placeholder to fill in, as its next: says.
        found = [problem for problem in rendered_problems(text, here="admin shell")
                 if not problem.endswith(" leaves <replicator-instance-role> to fill in")]
        assert found == [] and printed_problems(text) == [], name


LONGER_FETCH = f"./dfr-fetch-{Path(LONGER).stem}"


def test_dfr_fetch_s_blocks_are_dim_where_its_fd_is_a_terminal(tmp_path: Path) -> None:
    """dfr-fetch's two commands (less under next:, the run line under then:) are a block each:
    one line, no markers; a rehearsal's long name wraps each to 2 lines, between dim markers on a
    terminal, none of their escapes in ``> out.log``, NO_COLOR or TERM=dumb; the lines the same (a
    terminal on stderr gets only the live line of the wait for the host, taken away)."""
    directory, env = _admin_shell(tmp_path, clone_from_host())
    screen, err, status = _split(directory, env, ["./dfr-fetch", "clone"])
    assert status == 0 and err == "" and _blocks(screen) == [] and _unmarked(screen) == [], screen
    directory, env = _admin_shell(tmp_path / "longer", f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n", config=LONGER)
    screen, err, status = _split(directory, env, [LONGER_FETCH, "teardown"])
    assert status == 0 and err == "", err
    assert screen.count(f"\n  {DIM}{output.copy_marker(2, indent=2)[2:]}{OFF}\n") == 2, screen
    name = runnable.script_names("teardown", LONGER)[0]
    blocks = [["    less \\", f"      ~/dfr-setup/{name}"],
              ["    cd ~/dfr-setup && ./dfr-run \\", f"      {name.removeprefix('dfr-').removesuffix('.sh')} --local"]]
    assert _blocks(screen) == blocks
    assert sections(shown(screen))[-1][0] == "next: read it:" and "then: run that copy:" in sections(shown(screen))[-1]
    out, file, status = _split(directory, env, [LONGER_FETCH, "teardown"], terminal="stderr")
    assert status == 0 and shown(out) == "" and ESCAPE not in file and _blocks(file) == blocks, file
    for env_change in ({"NO_COLOR": "1"}, {"TERM": "dumb"}):
        quiet, _, _ = _split(directory, {**env, **env_change}, [LONGER_FETCH, "teardown"])
        assert ESCAPE not in quiet and _blocks(quiet) == blocks, quiet


PROMPT = "dfr-prompt> "


def _interactive(shell: str, home: Path, env: dict[str, str], steps: Sequence[tuple[str, bytes]]) -> str:
    """An interactive ``shell`` (no rc files) on a pseudo-terminal of 80x24, its prompt PROMPT:
    for each of ``steps``, once the screen shows its text (after the last write), its bytes in one
    write, as a terminal sends a paste (with no bracketed paste around it) or a key; ``exit`` at
    the prompt last. The whole screen as written."""
    rc = ["--norc", "--noprofile"] if Path(shell).name == "bash" else ["-f"]
    pid, fd = pty.fork()
    if pid == 0:                                            # the child: never returns
        try:
            os.chdir(home)
            os.execve(shell, [shell, *rc, "-i"], {**env, "PS1": PROMPT})
        finally:
            os._exit(127)
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 80, 0, 0))
    screen = b""
    todo = [*steps, (PROMPT, b"exit\n")]
    since = done = 0
    deadline = time.monotonic() + 60
    try:
        while time.monotonic() < deadline:
            if done < len(todo) and todo[done][0].encode() in screen[since:]:
                os.write(fd, todo[done][1])
                since, done = len(screen), done + 1
            if select.select([fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(fd, 4096)
                except OSError:                             # Linux: the child closed the terminal
                    break
                if not chunk:
                    break
                screen += chunk
    finally:
        os.close(fd)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        os.waitpid(pid, 0)
    assert done == len(todo), screen.decode(errors="replace")
    return screen.decode(errors="replace")


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_dfr_fetch_s_blocks_paste_one_at_a_time_into_an_interactive_shell(tmp_path: Path, shell_name: str) -> None:
    """What the screen asks, as a person does it: paste the block under next: (less), read and quit
    with q, then paste the block under then: (the run line), which asks before it runs anything.
    Each paste is one write to an interactive shell, as a terminal without bracketed paste sends
    it (a Mac's bash 3.2; zsh's is not wrapped here either): less gets only its own line and the
    run line runs once less is closed. One block of both gave the run line to less as keys, and it
    never ran (OPV-1 of the packed transport's review)."""
    shell = shell_or_skip(shell_name)
    if shutil.which("less") is None:
        pytest.skip("less is not installed")
    directory, env = _admin_shell(tmp_path, ran_marker(clone_from_host()))
    fetched, err, status = _split(directory, env, ["./dfr-fetch", "clone"])
    assert status == 0 and err == "", err
    lines = shown(fetched).splitlines()
    first, then = lines.index("next: read it:"), lines.index("then: run that copy:")
    read, run = lines[first + 1:then], lines[then + 1:]
    assert read == ["    less ~/dfr-setup/dfr-clone.sh"] and run == ["    cd ~/dfr-setup && ./dfr-run clone --local"]
    quiet = {key: value for key, value in env.items() if not key.startswith("LESS")}
    quiet.update({"LESSHISTFILE": "-", "BASH_SILENCE_DEPRECATION_WARNING": "1"})
    seen = (directory / "dfr-clone.sh").read_text().splitlines()[1][:40]   # less shows the script
    screen = ANSI.sub("", _interactive(shell, directory.parent, quiet, [
        (PROMPT, "".join(f"{line}\n" for line in read).encode()),
        (seen, b"q"),
        (PROMPT, "".join(f"{line}\n" for line in run).encode()),
        ("Type yes to run dfr-clone.sh: ", b"no\n"),
        ("nothing ran: yes was not typed", b"")]))
    assert "Pattern not found" not in screen and screen.count("Type yes to run dfr-clone.sh: ") == 1, screen
    assert screen.index(seen) < screen.index("dfr-run: dfr-clone.sh, the copy fetched at "), screen


@pytest.mark.parametrize("shell_name", ["bash", "zsh"])
def test_dfr_run_s_wrapped_command_is_a_block_that_runs_as_pasted(tmp_path: Path, shell_name: str) -> None:
    """A rehearsal's long name wraps dfr-run's run-it-again line (H15): 2 lines between the host's
    markers, which pasted into bash or zsh fetch the script and run it."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, LONGER)
    (tmp_path / "host-out").write_text(f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n")
    missing = shell_line(shell, tmp_path, home, run_command("teardown", LONGER, local=True).text)
    assert missing.returncode == 1 and _unmarked(missing.stderr) == [], missing.stderr
    (block,) = _blocks(missing.stderr)
    assert len(block) == 2 and " ".join(line.strip().removesuffix(" \\") for line in block) == \
        run_command("teardown", LONGER).text
    pasted = shell_line(shell, tmp_path, home, "\n".join(block) + " --yes")
    assert pasted.returncode == 0 and pasted.stdout.splitlines()[-1] == "ran", pasted.stderr


# --------------------------------------------------------------------------- 6. bold commands


BOLD = "\x1b[1m"


def _host_painted(block: Sequence[str]) -> str:
    """The host's colored copy block of these lines (output.copy_block: each line bold after its
    indent, dim markers from 2 lines on), its resets written as bash's ``\\e[m``."""
    return "\n".join(line.replace("\x1b[0m", OFF) for line in output.copy_block(list(block), color=True))


def _as_written(screen: str) -> str:
    """The screen as written, escapes and all, without the live line's clearings."""
    return "\n".join(re.sub(r"^.*\r\x1b\[K", "", line) for line in screen.replace("\r\n", "\n").split("\n"))


def test_a_script_s_commands_are_the_host_s_bold_blocks_on_the_terminal(tmp_path: Path) -> None:
    """Through dfr-run in a terminal each command line is bold after its indent, its markers dim:
    byte for byte the host's copy_block with color; a one-line command is bold without markers;
    a note at the commands' indent stays plain. The log has the same lines without an escape (and
    NO_COLOR or TERM=dumb: test_a_script_s_blocks_are_dim_on_the_terminal_and_the_same_lines_in_the_log)."""
    directory, screen = _stream_through_dfr_run(tmp_path)
    written = _as_written(screen)
    log = (directory / "stream.log").read_text()
    blocks = _blocks(log)
    assert len(blocks) == 1                     # the delete; the rebuild's 3 are a line each
    for block in (*blocks, *([line] for line in _rebuild(log))):
        assert f"\n{_host_painted(block)}\n" in written, written
    again = "    cd ~/dfr-setup && DELETE_FAILED=yes ./dfr-run stream"
    assert f"\n    {BOLD}{again.strip()}{OFF}\n" in written and f"\n{again}\n" in log
    assert "\n    or run it again with DELETE_FAILED=yes:\n" in written
    assert ESCAPE not in log and ANSI.sub("", written).count(BOLD) == 0


def test_cmd_paints_each_line_only_with_dfr_color(tmp_path: Path) -> None:
    """The scripts' cmd: without DFR_COLOR its lines as wrap prints them; with it each line bold
    after its indent (the continuation's too), the same text with the colors off."""
    long = "aws iam list-attached-role-policies --role-name dfr-dsql-cdc-c3611d53 --region ap-northeast-2"
    body = "\n".join([*setup_cmd._helper_lines(), setup_cmd._cmd(long), setup_cmd._cmd("dfr start")])
    plain = _bash_lines(tmp_path, body)
    colored = _bash_lines(tmp_path, body, {"DFR_COLOR": "1"})
    assert ESCAPE not in plain and ANSI.sub("", colored) == plain
    assert colored.splitlines() == [f"    {BOLD}{long.rsplit(' --region', 1)[0]} \\{OFF}",
                                    f"      {BOLD}--region ap-northeast-2{OFF}", f"    {BOLD}dfr start{OFF}"]


def test_the_canary_s_sql_stays_plain_and_its_dfr_command_is_bold(tmp_path: Path) -> None:
    """SQL statements are not commands to paste into the admin shell (R-A's exception): the canary's
    item prints them plain, without markers, while the host's dfr help m under the end's next: is
    bold."""
    ran = run_form(teardown_script(canary="unchecked"), tmp_path, ACCOUNT, env={"TEARDOWN": "yes", "DFR_COLOR": "1"})
    assert ran.code == 1, ran.err
    lines = ran.out.splitlines()
    assert f"    {BOLD}dfr help m{OFF}" in lines
    sql = [line for line in lines if line.lstrip().startswith(("SELECT ", "DROP "))]
    assert len(sql) == 3 and all(ESCAPE not in line for line in sql), sql
    assert _blocks(ran.out) == [block for block in _blocks(ran.out) if not block[0].lstrip().startswith("SELECT")]


def test_dfr_fetch_s_blocks_are_the_host_s_bold_blocks_on_its_terminal(tmp_path: Path) -> None:
    """dfr-fetch's less line and its run line: each the host's colored copy block, byte for byte,
    on a terminal; 1 line each, and 2 between markers for a rehearsal's long name."""
    directory, env = _admin_shell(tmp_path, clone_from_host())
    screen, err, status = _split(directory, env, ["./dfr-fetch", "clone"])
    assert status == 0 and err == "", err
    for line in ("    less ~/dfr-setup/dfr-clone.sh", "    cd ~/dfr-setup && ./dfr-run clone --local"):
        assert f"\n{_host_painted([line])}\n" in _as_written(screen), screen
    directory, env = _admin_shell(tmp_path / "longer", f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n", config=LONGER)
    screen, err, status = _split(directory, env, [LONGER_FETCH, "teardown"])
    assert status == 0 and err == "", err
    blocks = _blocks(screen)
    assert len(blocks) == 2 and all(f"\n{_host_painted(block)}\n" in _as_written(screen) for block in blocks), screen


def test_dfr_run_s_wrapped_command_is_bold_on_the_terminal_its_fd_is(tmp_path: Path) -> None:
    """dfr-run's run-it-again line (a rehearsal's long name: 2 lines) on stderr: the host's colored
    block when stderr is the terminal; plain in ``2> err.log`` while stdout is one."""
    directory, env = _admin_shell(tmp_path, f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n", config=LONGER)
    name = runnable.script_names("teardown", LONGER)[1].removesuffix(".log")
    screen, out, status = _split(directory, env, ["./dfr-run", name, "--local"], terminal="stderr")
    assert status == 1 and out == "", out
    (block,) = _blocks(screen)
    assert f"\n{_host_painted(block)}\n" in _as_written(screen), screen
    shown_out, err_log, status = _split(directory, env, ["./dfr-run", name, "--local"])
    assert status == 1 and shown_out == "" and ESCAPE not in err_log and _blocks(err_log) == [block], err_log


# --------------------------------------------------------------------------- 7. then: and [host]


BOLD_BLUE = "\x1b[1;34m"
SAID_LABELS = [("", "", "next: [host] start replication (getting started, Start replication):"),
               ("", "", "then: [host] only if the replicator says the CDC stream was replaced, accept newstream1"
                        " and load every table again:"),
               ("", "", "then: run it again"),
               ("     → ", "       ", "[host] write it, then start replication:"),
               ("     → ", "       ", "see what, detach it, then delete the role:"),
               ("", "", "first, [host]: the host part did not drop the DSQL canary"),
               ("  1. ", "     ", "the host's [host] tag inside an item"),
               ("", "", "a line that says then: [host] inside it"),
               ("", "", "then:")]


def _labelled(line: str) -> str:
    """The host's labelled line (output.labelled with color), its resets written as bash's."""
    return output.labelled(line, color=True).replace("\x1b[0m", OFF)


def test_say_paints_then_and_the_host_tag_as_the_host_s_labelled(tmp_path: Path) -> None:
    """say paints, once the text is wrapped, a leading next: or then: bold cyan and the [host] tag
    right after it, or after a "→ " start, bold blue: each line byte for byte what the host's
    labelled paints; "first, [host]:", an item's text and a tag inside a line stay plain, the
    wrapped line's rest too; without DFR_COLOR no escape."""
    body = "\n".join(f"say {shlex.quote(first)} {shlex.quote(pad)} {shlex.quote(text)}"
                     for first, pad, text in SAID_LABELS)
    plain = run_script(_probe(body), tmp_path / "plain", defaults=(), name="probe.sh")
    colored = run_script(_probe(body), tmp_path / "colored", defaults=(), name="probe.sh", env={"DFR_COLOR": "1"})
    assert plain.code == colored.code == 0 and ESCAPE not in plain.out, plain.err + colored.err
    assert ANSI.sub("", colored.out) == plain.out and len(plain.out.splitlines()) == len(SAID_LABELS) + 1
    assert colored.out.splitlines() == [_labelled(line) for line in plain.out.splitlines()]
    assert colored.out.count(BOLD_BLUE) == 3 and colored.out.count(BOLD_CYAN) == 4
    assert plain.out.splitlines()[2] == "newstream1 and load every table again:"       # the wrap's, plain


def test_the_canary_s_preview_row_is_painted_as_a_bang_row(tmp_path: Path) -> None:
    """G11-06's variant: a canary the host part did not drop is one ! row of the preview (and of
    the dry run), yellow on its whole line as every ! step, no "first, [host]:" block of its own before
    the question; plain without DFR_COLOR."""
    row = "the DSQL canary is not dropped: run dfr teardown on the host first"
    colored = run_form(teardown_script(canary="unchecked"), tmp_path / "colored", ACCOUNT, env={"DFR_COLOR": "1"})
    plain = run_form(teardown_script(canary="unchecked"), tmp_path / "plain", ACCOUNT)
    assert colored.code == plain.code == 2, colored.out + plain.out
    # Yellow on the whole row (decision C (colors) of the 2026-12-20 retest).
    assert f"\n  \x1b[33m! {row}{OFF}\n" in colored.out, colored.out
    assert f"\n  ! {row}\n" in plain.out and ESCAPE not in plain.out, plain.out
    assert "first, [host]" not in plain.out + colored.out


@pytest.mark.parametrize("env", [{}, {"NO_COLOR": "1"}, {"TERM": "dumb"}])
def test_dfr_fetch_s_step_for_a_form_the_host_does_not_have_is_painted_as_its_others(
        tmp_path: Path, env: dict[str, str]) -> None:
    """A form the host does not have (the no-clone spec's Q2, b): dfr-fetch's refused line 1 and
    its next: [admin shell] to run it as one of its forms go to stderr, the lead bold red, the
    label bold cyan, the tag bold blue (as the scripts' say paints it) and the command bold when
    stderr is a terminal (not with NO_COLOR or TERM=dumb), and never in ``2> err.log``: the same
    lines plain, once the live line of the wait for the host is taken away (NO_COLOR keeps it,
    uncolored; a dumb terminal gets none)."""
    directory, base = _admin_shell(tmp_path, "")
    (tmp_path / "host-err").write_text(no_such_form(NEW_FORM))
    screen, out, status = _split(directory, {**base, **env}, ["./dfr-fetch", NEW_FORM], terminal="stderr")
    assert status == 2 and out == "", out
    forms = "run it as prepare, clone, access, stream or teardown:"
    step = f"next: [admin shell] {forms}"
    if env:
        assert ANSI.search(screen) is None and (ESCAPE in screen) == ("NO_COLOR" in env), screen
    else:
        assert f"{BOLD_RED}error:{OFF} the host has no form {NEW_FORM}\n" in screen, screen
        painted = f"{BOLD_CYAN}next:{OFF} {BOLD_BLUE}[admin shell]{OFF} {forms}"
        assert f"\n{painted}\n    {BOLD}cd ~/dfr-setup && ./dfr-fetch <form>{OFF}\n" in screen, screen
    shown_out, err_log, status = _split(directory, {**base, **env}, ["./dfr-fetch", NEW_FORM])
    assert status == 2 and shown_out == "" and ESCAPE not in err_log and shown(screen) == err_log, err_log
    assert err_log.endswith(f"error: the host has no form {NEW_FORM}\n\n{step}\n"
                            "    cd ~/dfr-setup && ./dfr-fetch <form>\n")


def _named_stream_through_dfr_run(tmp_path: Path, env: Optional[dict[str, str]] = None) -> tuple[Path, str]:
    """``./dfr-run stream --yes --local`` in a terminal for a configuration that names the old
    stream: next: [host] names the new one, then: [host] the rebuild."""
    script = stream_script(clone_config().with_cdc_stream("old1"))
    directory, base = _home(tmp_path, "dfr-stream.sh", script, [*STREAM_FAILED, *DEFAULTS])
    screen, status = _terminal(directory, {**base, **(env or {})}, ["stream", "--yes", "--local"])
    assert status == 0, screen
    return directory, screen


def test_a_script_s_then_and_host_tags_are_painted_on_the_terminal_only(tmp_path: Path) -> None:
    """Through dfr-run in a terminal: the stream's next: [host] and then: [host] lines as the host's
    labelled paints them; NAME.log has the plain lines; NO_COLOR and TERM=dumb paint nothing."""
    directory, screen = _named_stream_through_dfr_run(tmp_path)
    written = _as_written(screen).split("\n")
    log = (directory / "stream.log").read_text()
    labels = [line for line in log.splitlines() if line.startswith(("next:", "then:"))]
    # The rebuild's commands each ask, so each after the first goes under its own then: [host]:.
    assert [line.split(" [host]")[0] for line in labels] == ["next:", "then:", "then:", "then:"], labels
    for line in labels:
        assert _labelled(line) in written, (line, written)
    assert ESCAPE not in log
    for n, env in enumerate(({"NO_COLOR": "1"}, {"TERM": "dumb"})):
        _, quiet = _named_stream_through_dfr_run(tmp_path / f"quiet{n}", env)
        assert ANSI.search(quiet) is None and all(line in shown(quiet).split("\n") for line in labels), quiet


def test_an_item_s_host_tag_after_its_arrow_is_bold_blue(tmp_path: Path) -> None:
    """need's "→ [host] ..." under an item (the clone with its host offline): the tag bold blue as
    the host's labelled paints a "→" line, the arrow and the note plain."""
    offline = ["*describe-instance-information*) echo ConnectionLost;;"]
    colored = run_script(clone_script(), tmp_path / "colored", offline, env={"DFR_COLOR": "1"})
    plain = run_script(clone_script(), tmp_path / "plain", offline)
    assert colored.code == plain.code == 1
    arrows = [line for line in plain.out.splitlines() if line.lstrip().startswith("→ [host] ")]
    assert len(arrows) == 2, plain.out
    for line in arrows:
        assert _labelled(line) in colored.out.splitlines() and f"→ {BOLD_BLUE}[host]{OFF} " in _labelled(line)
    def timeless(text: str) -> str:                      # each run pins its own cutover_at
        return re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", "<time>", text)

    assert timeless(ANSI.sub("", colored.out)) == timeless(plain.out)
