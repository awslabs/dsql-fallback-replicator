# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``~/dfr-setup/dfr-fetch`` and ``~/dfr-setup/dfr-run`` (D25, S24, §7.6), which the preparation
script writes before its guards and its first AWS step, under bash and zsh with a stub ``aws``: every
later script is ``./dfr-run <name>``, which gets it through ``dfr-fetch``, shows it with the values
it will use, asks (a pseudo-terminal types the word), then runs it; ``./dfr-fetch <form>`` stays
for reading a script first. Also the run lines an operator pastes: at most 76 columns (H15), and
none whose wrap changes what it runs (the hands-on's zsh ran the wrapped second half of a long run
line, ``2>&1 | tee clone.log)``, as a NULLCMD and waited). The preparation is ``prepare`` since the
2026-12-07 hands-on test; ``setup``, its old name, still runs its own files (S7). Since that test
the bootstrap and tools-only blocks stop at their first failure (an expired token printed five
errors): pasted with a stub aws that refuses, fails on the host, gives up or cuts the output short,
and under noclobber, each says the cause and one line, runs nothing and ends with status 1."""

from __future__ import annotations

import ast
import json
import os
import pty
import re
import shutil
import string
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator import runnable
from dsql_fallback_replicator.cli import output, setup_cmd
from dsql_fallback_replicator.cli.surface import TOOLS_VERSION
from dsql_fallback_replicator.runnable import (BINARY, BLOCK_WIDTH, FETCH_ALIASES, FETCH_FORMS, NOTHING_CAME,
                                               SCRIPT_END, admin_shell_setup, admin_shell_tools, fetch_command,
                                               run_command)

from .runnable_checks import printed_problems, problems, rendered_problems
from .setup_harness import (INSTANCE, PREPARE, SERVICE_CONFIG, STS, bash_or_skip, clone_config, denied, run_script,
                            run_typing)

REGION = "ap-northeast-2"
REHEARSAL = "/etc/dsql-fallback-replicator/rehearsal.yaml"
LONG = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production.yaml"
# Long enough that dfr-fetch's and dfr-run's commands no longer fit on one line.
LONGER = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-production-seoul-2026-12.yaml"
# A stem of 27: the bootstrap block's run line, broken after its &&, was 73 with its backslash
# (the review of the first-failure change).
STAGING = "/etc/dsql-fallback-replicator/rehearsal-ecommerce-staging.yaml"
SHELLS = ["bash", "zsh"]


def shell_or_skip(name: str) -> str:
    bash_or_skip()                                  # dfr-fetch and dfr-run are bash scripts
    found = shutil.which(name)
    if found is None:
        pytest.skip(f"{name} is not installed")
    return found


def _stem(config: Optional[str]) -> str:
    return "-" + Path(config).stem if config and config != SERVICE_CONFIG else ""


def install(tmp_path: Path, config: Optional[str] = None, instance: Optional[str] = INSTANCE) -> Path:
    """~/dfr-setup with dfr-fetch (for ``config``) and dfr-run, as the preparation script writes them."""
    home = tmp_path / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in ((f"dfr-fetch{_stem(config)}", setup_cmd.fetch_script(instance, REGION, config)),
                       ("dfr-run", setup_cmd.run_script())):
        (directory / name).write_text(text)
        (directory / name).chmod(0o755)
    return home


# The host's packer (setup_cmd.packed), run by the stub on the host's plain output: what a
# --packed request gets (a test of packed itself pins it to this).
PACK = ("import base64, gzip, sys\n"
        "sys.stdout.write(base64.encodebytes(gzip.compress(sys.stdin.buffer.read(), compresslevel=9, mtime=0))"
        ".decode('ascii'))\n")
# What a host before --packed answers on stderr (argparse, exit 2), measured at a34125c.
OLD_HOST = ("usage: dsql-fallback-replicator [CONFIG.yaml] setup [-h] [--debug]\n"
            "                                                    [--no-color]\n"
            "                                                    [FORM]\n"
            "error: unrecognized arguments: --packed\n\n"
            "  next: see its options:\n"
            "    dfr setup --help\n")
OLD_HOST_TOOLS = ("usage: dsql-fallback-replicator [CONFIG.yaml] setup [-h] [--debug]\n"
                  "                                                    [--no-color]\n"
                  "                                                    [FORM]\n"
                  "error: argument FORM: invalid choice: 'tools'\n"
                  "  why: choose from 'prepare', 'clone', 'stream', 'teardown',\n"
                  "       'cloudformation', 'sql', 'ddl'\n\n"
                  "  next: see its options:\n"
                  "    dfr setup --help\n")


def _stub(tmp_path: Path, arms: Sequence[str]) -> Path:
    """A stub aws that records its calls and answers Session Manager as the host would: the host's
    output is the file ``host-out``, its stderr ``host-err``. As the AWS CLI's text output does,
    a newline of its own follows each (after the script's own last newline).

    A request that asks ``--packed`` (the blocks' parameters, dfr-fetch's dfr-fetch.json) gets the
    host's output packed, as this version's host prints it (``PACK``), or ``host-out.packed`` as
    it is when a test wrote one (a cut or a changed payload); an empty ``host-out`` (a host that
    printed nothing) is nothing either way. With a file ``old-host``, the host is one before
    --packed: such a request gets nothing on stdout and ``old-host``'s text on stderr; a plain one
    gets ``host-out``. A plain request gets ``host-out.plain`` and ``host-err.plain`` instead when a
    test wrote them (this host's refusal of a plain script past SSM_SAFE). Every call is in
    ``calls``; the request of each send-command in ``asked``."""
    stub = tmp_path / "bin"
    stub.mkdir(exist_ok=True)
    (stub / "pack.py").write_text(PACK)
    body = "".join(f"  {arm}\n" for arm in arms)
    packed = f"{tmp_path}/asked-packed"
    (stub / "aws").write_text(
        f'#!/bin/sh\necho "$*" >> {tmp_path}/calls\ncase "$*" in\n{body}  {STS}\n'
        '  "ssm send-command"*)\n'
        '    case "$*" in *file://dfr-fetch.json*) asked=$(cat dfr-fetch.json);; *) asked="$*";; esac\n'
        f'    printf \'%s\\n\' "$asked" >> {tmp_path}/asked\n'
        f'    case "$asked" in *--packed*) : > {packed};; *) rm -f {packed};; esac\n'
        "    echo command-1;;\n"
        '  "ssm wait command-executed"*) ;;\n'
        f"  *StandardOutputContent*) if [ ! -e {packed} ] && [ -e {tmp_path}/host-out.plain ]; then\n"
        f"      cat {tmp_path}/host-out.plain\n"
        f"    elif [ ! -e {packed} ]; then cat {tmp_path}/host-out 2> /dev/null || true\n"
        f"    elif [ -e {tmp_path}/old-host ]; then :\n"
        f"    elif [ -e {tmp_path}/host-out.packed ]; then cat {tmp_path}/host-out.packed\n"
        f"    elif [ -s {tmp_path}/host-out ]; then {sys.executable} -I {stub}/pack.py < {tmp_path}/host-out; fi\n"
        "    echo;;\n"
        f"  *StandardErrorContent*) if [ -e {packed} ] && [ -e {tmp_path}/old-host ]; then cat {tmp_path}/old-host\n"
        f"    elif [ ! -e {packed} ] && [ -e {tmp_path}/host-err.plain ]; then cat {tmp_path}/host-err.plain\n"
        f"    else cat {tmp_path}/host-err 2> /dev/null || true; fi; echo;;\n"
        "esac\n")
    (stub / "aws").chmod(0o755)
    return stub


def stub_first(stub: Path, environment: dict[str, str]) -> None:
    """The stub is the aws the run finds, in its exact environment: never a real one."""
    found = shutil.which("aws", path=environment["PATH"])
    assert found == str(stub / "aws"), found


def asked(tmp_path: Path) -> list[str]:
    """What each send-command asked the host, in order (the blocks' parameters, dfr-fetch's JSON)."""
    path = tmp_path / "asked"
    return path.read_text().splitlines() if path.exists() else []


def shell_line(shell: str, tmp_path: Path, home: Path, line: str, arms: Sequence[str] = (),
               env: Optional[dict[str, str]] = None) -> subprocess.CompletedProcess[str]:
    """``line`` as the operator pastes it, in ``shell`` (zsh on a Mac, bash in CloudShell), without
    a terminal."""
    stub = _stub(tmp_path, arms)
    environment = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", **(env or {})}
    stub_first(stub, environment)
    return subprocess.run([shell, "-c", line], cwd=tmp_path, capture_output=True, text=True, timeout=60,
                          stdin=subprocess.DEVNULL, env=environment)


def calls(tmp_path: Path) -> list[str]:
    path = tmp_path / "calls"
    return path.read_text().splitlines() if path.exists() else []


def host_command(home: Path) -> str:
    [command] = json.loads((home / "dfr-setup" / "dfr-fetch.json").read_text())["commands"]
    return command


# The line dfr-run writes into NAME.log before each run's output: which run, and when (qw18 of the
# benchmark review of 2026-12-09: the log keeps every run, after a blank line from the second on).
LOG_STAMP = r"# \./dfr-run [\w-]+, \d{4}-\d\d-\d\d \d\d:\d\d UTC"
# dfr-run's last line in NAME.log after a script that asks itself (G05-clone-ready), {} its exit status.
LOG_ENDED = r"# ended \d{{4}}-\d\d-\d\d \d\d:\d\d UTC, exit {}"
# dfr-fetch's failure screens (the 2026-12-19 retest, problems 17, 29 and 71): line 1 with its lead,
# one tagged next: with the line that runs it again (dfr-run's under DFR_RUN), details: when there
# is a file to read; nothing else (AWS's raw error stays in dfr-fetch.err).
CUT = "error: the script came incomplete from the host"
NO_ID = "error: the replicator host's instance id is not known"
# Its step: the line with I= in it (the second review of the 2026-12-19 fixes: I= in front of the
# whole line set it for cd alone).
NO_ID_STEP = "put the host's instance id in, then run it again"
EXPIRED_SAID = "refused: this shell's AWS credentials expired"
RENEW_NEXT = "renew this shell's AWS credentials, then run it again"
# A call IAM denied whose answer names the action: its name on line 1, the scripts' end's next:
# (the retest of 2026-12-23), AWS's answer under details: (whose policy denies it).
DENIED_NEXT = "once this shell's credentials allow it, run it again"
FETCH_ERR = "~/dfr-setup/dfr-fetch.err"


def _fail_screen(line: str, step: str, again: str = "./dfr-fetch clone", details: str = "") -> list[str]:
    return [line, "", f"next: [admin shell] {step}:", f"    cd ~/dfr-setup && {again}",
            *(["", f"details: {details}"] if details else [])]


def logged(path: Path) -> str:
    """NAME.log of one run: the script's output, after the stamp line dfr-run wrote before it."""
    stamp, _, rest = path.read_text().partition("\n")
    assert re.fullmatch(LOG_STAMP, stamp), stamp
    return rest


def logged_bytes(path: Path) -> bytes:
    """``logged``, for a log whose bytes are not all UTF-8."""
    stamp, _, rest = path.read_bytes().partition(b"\n")
    assert re.fullmatch(LOG_STAMP, stamp.decode()), stamp
    return rest


def clone_from_host() -> str:
    """What dfr setup clone prints on the host."""
    return setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                  host_groups=["sg-0aaa1111bbbb2222c"])


# --------------------------------------------------------------------------- dfr-fetch


def test_both_tools_say_their_version_on_their_second_line() -> None:
    """S35: dfr alone tells an admin shell's old dfr-run from the preparation's activity line. 3
    since the 2026-12-07 hands-on test: tools 2 know no prepare, and their dfr-run gives the script
    no terminal on fd 4 (the live wait line); 4 since the review of 2026-12-08: dfr-run's values
    paste as shown and are colored by whose they are (V1-V3). Still 4 after the visual style v2's
    P4 (V2-18): its log line's wording and LC_ALL=C on its sed (a rare byte) need no new tools,
    and an older dfr-run keeps its old line."""
    for text in (setup_cmd.fetch_script(INSTANCE, REGION), setup_cmd.fetch_script(INSTANCE, REGION, LONG),
                 setup_cmd.run_script()):
        assert text.splitlines()[1] == f"# dfr-tools {TOOLS_VERSION}"      # test_surface pins the number
    # tee ignores Ctrl-C; the screen gets the output through cat on dfr-run's own stdout (no path
    # opened again, PASTE-4), the log without escapes, a line at a time (sed -u, PASTE-1; R-C), its
    # bytes as they are (LC_ALL=C, V2-18).
    # Since the benchmark review of 2026-12-09 (qw18) the log keeps every run (>>), each after its
    # stamp line, also in tools 5: an older dfr-run keeps writing the last run's alone.
    assert (' 4>&2 2>&1 |\n    (trap \'\' INT; tee >(LC_ALL=C sed -u $\'s/\\e[^m]*m//g\' 2>&1 >>"$name.log") | cat)'
            ' || code=$?' in setup_cmd.run_script())


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_fetch_gets_the_script_shows_its_values_and_its_run_line(tmp_path: Path, shell_name: str) -> None:
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    script = clone_from_host()
    (tmp_path / "host-out").write_text(script)
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    assert done.returncode == 0, done.stderr
    # Asked packed (tools 5): what it saved is the host's script byte for byte, unpacked.
    assert host_command(home) == "/usr/local/bin/dfr setup clone --packed"
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == script
    send = next(c for c in calls(tmp_path) if c.startswith("ssm send-command"))
    assert f"--region {REGION} --instance-ids {INSTANCE} --document-name AWS-RunShellScript" in send
    lines = done.stdout.splitlines()
    # In sections, one blank line apart, the first apart from the pasted line (R-B).
    assert lines[:4] == ["", f"dfr-fetch: dfr setup clone on {INSTANCE} ({REGION}),",
                         "saved as dfr-clone.sh (complete)", ""]
    values = lines[4:-5]
    assert [v.split("=", 1)[0] for v in values if not v.startswith("#")] == [
        "REGION", "REPLICATOR_ROLE", "HOST_INSTANCE", "HOST_GROUPS", "SOURCE_CLUSTER", "FALLBACK_CLUSTER"]
    # The copy just read is the one that runs: --local (S24).
    # The R4 shape (ADM-19): what to do, then its command; the run line under then:, a block of
    # its own, since less reads the terminal: pasted with it, the run line was less's keys in a
    # shell without bracketed paste (OPV-1 of the packed transport's review).
    assert lines[-5:] == ["", "next: read it:", "    less ~/dfr-setup/dfr-clone.sh", "then: run that copy:",
                          "    " + run_command("clone", local=True).text]
    assert printed_problems(done.stdout + done.stderr) == [] and done.stderr == ""


@pytest.mark.parametrize("form", FETCH_FORMS)
def test_dfr_fetch_takes_every_form_of_fetch_forms(tmp_path: Path, form: str) -> None:
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(f"main() {{\n  :\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell_or_skip("bash"), tmp_path, home, fetch_command(form).text)
    assert done.returncode == 0, done.stderr
    name, log = runnable.script_names(form, None)
    # dfr setup alone for the preparation: a host of every version prints it (one before the
    # 2026-12-07 rename knows no prepare form).
    assert host_command(home) == f"/usr/local/bin/dfr {'setup' if form == 'prepare' else 'setup ' + form} --packed"
    assert (home / "dfr-setup" / name).exists()
    assert done.stdout.splitlines()[-1] == "    " + run_command(form, local=True).text == \
        f"    cd ~/dfr-setup && ./dfr-run {log.removesuffix('.log')} --local"


# What follows ./dfr-fetch on the line that is not one word of lower-case ASCII letters: none, two
# words, a capital, a digit, a -, a /, an _, a letter past ASCII, a space inside the word, an empty
# word, one letter more than FORM_MAX, and each word of dfr setup that is no admin-shell script
# (NOT_FETCHED: the host's own forms, setup aws and setup tools; F1 and F2 of the generic forms'
# review; admin-policy, batch D's, which its - refuses). In the C locale and in en_US.UTF-8, where
# a range such as [a-z] takes capitals in some versions of bash. Another word of lower-case letters is a form a newer host may have: the host
# decides (test_a_form_the_host_does_not_have_saves_nothing_and_names_the_forms_it_knows).
TOO_LONG = "a" * (setup_cmd.FORM_MAX + 1)
MALFORMED_FORMS = ["", "clone stream", "CLONE", "Access", "aCCESS", "access2", "acc-ess", "acc/ess", "../dfr-clone",
                   "-access", "--yes", "acc_ess", "accéss", "'access stream'", "''", TOO_LONG, "admin-policy",
                   *setup_cmd.NOT_FETCHED]
LOCALES = ["C", "en_US.UTF-8"]


@pytest.mark.parametrize("words", MALFORMED_FORMS)
@pytest.mark.parametrize("locale", LOCALES)
def test_dfr_fetch_gives_its_usage_for_anything_else(tmp_path: Path, words: str, locale: str) -> None:
    """Not a form of FETCH_FORMS nor one word of at most FORM_MAX lower-case letters that dfr setup
    does not have for the host's operator alone: the usage, which names the forms only, and no AWS
    call; nothing saved (``./dfr-fetch tools`` saved the whole preparation as dfr-tools.sh)."""
    home = install(tmp_path)
    done = shell_line(shell_or_skip("bash"), tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch {words}".rstrip(),
                      env={"LC_ALL": locale})
    assert done.returncode == 2 and done.stdout == ""
    assert calls(tmp_path) == [] and list((home / "dfr-setup").glob("dfr-*.sh")) == []
    assert re.sub(r"\s+", " ", done.stderr).strip() == (
        f"usage: ./dfr-fetch FORM, where FORM is one of: {' '.join(FETCH_FORMS)}")
    assert calls(tmp_path) == []


@pytest.mark.parametrize("config", [None, REHEARSAL])
def test_dfr_fetch_takes_setup_the_preparation_s_old_name_with_its_own_file(tmp_path: Path,
                                                                            config: Optional[str]) -> None:
    """S7: an earlier note's ./dfr-fetch setup gets the preparation from dfr setup alone, as before,
    saved as dfr-setup.sh (not dfr-prepare.sh), and names the run line of that copy; the usage
    names the forms only."""
    home = install(tmp_path, config)
    (tmp_path / "host-out").write_text(f"main() {{\n  :\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell_or_skip("bash"), tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{_stem(config)} setup")
    assert done.returncode == 0, done.stderr
    remote = "/usr/local/bin/dfr" if config is None else f"sudo -u dfr {BINARY} {config}"
    assert host_command(home) == f"{remote} setup --packed"
    stem = _stem(config)
    assert sorted(p.name for p in (home / "dfr-setup").glob("dfr-*.sh")) == [f"dfr-setup{stem}.sh"]
    assert done.stdout.splitlines()[-1] == f"    cd ~/dfr-setup && ./dfr-run setup{stem} --local"
    assert FETCH_ALIASES == {"setup": "prepare"} and "setup" not in FETCH_FORMS


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_fetch_refuses_a_script_that_did_not_come_whole(tmp_path: Path, shell_name: str) -> None:
    """Session Manager keeps the first 24,000 characters; a dfr setup that failed on the host prints
    nothing to stdout and its error to stderr: that error is the screen, as the host printed it
    (its own line 1 and next:, the 2026-12-19 retest), exit 1. Nothing is saved: a copy fetched
    before stays as it was."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    earlier = f"main() {{\n  echo earlier\n}}\n{SCRIPT_END}\n"
    (home / "dfr-setup" / "dfr-clone.sh").write_text(earlier)
    (tmp_path / "host-out").write_text(clone_from_host()[:5000])
    (tmp_path / "host-err").write_text("error: target.clone_of is not set\n")
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    assert done.returncode == 1
    assert done.stderr.splitlines() == ["error: target.clone_of is not set"]
    assert "dfr-run" not in done.stdout
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier
    (tmp_path / "host-out").write_text("")
    assert shell_line(shell, tmp_path, home, fetch_command("teardown").text).returncode == 1
    assert not (home / "dfr-setup" / "dfr-teardown.sh").exists()


def test_a_rehearsal_s_dfr_fetch_has_names_of_its_own(tmp_path: Path) -> None:
    home = install(tmp_path, REHEARSAL)
    (tmp_path / "host-out").write_text(f"main() {{\n  :\n}}\n{SCRIPT_END}\n")
    line = fetch_command("clone", REHEARSAL).text
    assert line == "cd ~/dfr-setup && ./dfr-fetch-rehearsal clone"
    done = shell_line(shell_or_skip("zsh"), tmp_path, home, line)
    assert done.returncode == 0, done.stderr
    assert host_command(home) == f"sudo -u dfr {BINARY} {REHEARSAL} setup clone --packed"
    assert (home / "dfr-setup" / "dfr-clone-rehearsal.sh").exists()
    assert done.stdout.splitlines()[-1] == "    " + run_command("clone", REHEARSAL, local=True).text
    assert run_command("clone", REHEARSAL).text == "cd ~/dfr-setup && ./dfr-run clone-rehearsal"


def test_dfr_fetch_without_the_host_s_id_asks_for_it(tmp_path: Path) -> None:
    """Printed away from the host, the preparation script does not know it: I= on the line gives it.
    Without it, one screen (the 2026-12-19 retest): a usage mistake (error:), and next: with the
    line that has I= in it, which is the one that works (I= in front of cd set it for cd alone)."""
    home = install(tmp_path, instance=None)
    (tmp_path / "host-out").write_text(f"main() {{\n  :\n}}\n{SCRIPT_END}\n")
    bash = shell_or_skip("bash")
    done = shell_line(bash, tmp_path, home, fetch_command("clone").text)
    assert done.returncode == 2 and calls(tmp_path) == []
    assert done.stderr.splitlines() == _fail_screen(NO_ID, NO_ID_STEP, "I=<instance-id> ./dfr-fetch clone")
    given = shell_line(bash, tmp_path, home, done.stderr.splitlines()[-1].strip().replace(
        "<instance-id>", "i-0fedcba9876543210"))
    assert given.returncode == 0, given.stderr
    assert "--instance-ids i-0fedcba9876543210 " in calls(tmp_path)[0]


@pytest.mark.parametrize("config", [None, LONG, LONGER])
def test_dfr_fetch_and_dfr_run_print_lines_that_paste(tmp_path: Path, config: Optional[str]) -> None:
    """Every line within 76 columns, a rehearsal's long names included (H15): what dfr-fetch and
    dfr-run print when the script comes whole, when it is cut, and when it is not there."""
    bash = shell_or_skip("bash")
    home = install(tmp_path, config)
    texts = []
    for form in FETCH_FORMS:
        (tmp_path / "host-out").write_text(f"main() {{\n  :\n}}\n{SCRIPT_END}\n")
        done = shell_line(bash, tmp_path, home, fetch_command(form, config).text)
        texts += [done.stdout, done.stderr]
        done = shell_line(bash, tmp_path, home, run_command(form, config).text)
        texts += [done.stdout, done.stderr]
        (tmp_path / "host-out").write_text("cut")
        done = shell_line(bash, tmp_path, home, fetch_command(form, config).text)
        texts += [done.stdout, done.stderr]
        done = shell_line(bash, tmp_path, home, run_command(form, config).text)
        texts += [done.stdout, done.stderr]
        name = runnable.script_names(form, config)[0]
        (home / "dfr-setup" / name).write_text("cut short\n")
        texts.append(shell_line(bash, tmp_path, home, run_command(form, config, local=True).text).stderr)
        (home / "dfr-setup" / name).unlink()
        texts.append(shell_line(bash, tmp_path, home, run_command(form, config, local=True).text).stderr)
    texts.append(shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{_stem(config)}").stderr)
    texts.append(shell_line(bash, tmp_path, home, "cd ~/dfr-setup && ./dfr-run").stderr)
    for text in texts:
        assert printed_problems(text) == [] and wrap_problems(text) == [], text


# --------------------------------------------------------------------------- dfr-run (S24)


def in_terminal(shell: str, tmp_path: Path, home: Path, line: str, typed: str,
                env: Optional[dict[str, str]] = None) -> subprocess.CompletedProcess[str]:
    """``line`` pasted in a terminal (stdin a pseudo-terminal) where the operator types ``typed``;
    stdout and stderr are kept apart."""
    stub = _stub(tmp_path, [])
    environment = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", **(env or {})}
    stub_first(stub, environment)
    main_fd, terminal = pty.openpty()
    try:
        return run_typing([shell, "-c", line], terminal, main_fd, typed, cwd=tmp_path, timeout=60, env=environment)
    finally:
        os.close(terminal)
        os.close(main_fd)


def ran_marker(script: str, *, asks: bool = False) -> str:
    """The clone's script with a line after its values (and the helpers' first line, where
    dfr-run's view of them stops) that says it ran, with the values it got, and stops: the stub aws
    answers Session Manager only. Without its dfr-asks mark (``asks=False``), as a host before the
    2026-12-18 redesign printed it: dfr-run shows its own view and asks first (tools 5's way, kept
    for such a script and the forms that do not ask themselves); with it, dfr-run lets the script
    preview and ask (G05), and the line says how it was run."""
    said = "RAN REGION=$REGION HOST_GROUPS=$HOST_GROUPS"
    if asks:
        said += " DFR_TOOLS=${DFR_TOOLS-} DFR_SCREEN=${DFR_SCREEN-} DFR_YES=${DFR_YES-} DFR_LOCAL=${DFR_LOCAL-}"
    marked = f'exec 3>&2\necho "{said}"; exit 0\n'
    assert script.count("\nexec 3>&2\n") == 1 and script.count(f"\n{setup_cmd.ASKS_MARK}\n") == 1
    if not asks:
        script = script.replace(f"\n{setup_cmd.ASKS_MARK}\n", "\n", 1)
    return script.replace("\nexec 3>&2\n", "\n" + marked, 1)


CLONE_TITLE = ["# dsql-fallback-replicator 0.1.0: the fallback target for",
               "# /etc/dsql-fallback-replicator/config.yaml"]


def shown_values(out: str) -> list[str]:
    """dfr-run's NAME=value lines, without their indent: they are indented 2 under their heading
    (R-B), and none is left at column 0."""
    lines = out.splitlines()
    assert [line for line in lines if re.match(r"^[A-Z_]+=", line)] == []
    return [line[2:] for line in lines if re.match(r"^  [A-Z_]+=", line)]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_clone_gets_shows_asks_and_runs_on_yes(tmp_path: Path, shell_name: str) -> None:
    """The cut over day's one command: it gets the script from the host, shows its first line, the
    values as the run uses them and what it creates, asks on stderr, then runs it, keeping its
    log (S24)."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = in_terminal(shell, tmp_path, home, run_command("clone").text, "yes\n")
    assert done.returncode == 0, done.stderr
    out = done.stdout.splitlines()
    # In sections, one blank line apart, the first apart from the pasted line (R-B): where it came
    # from with the script's first line, the values, what it creates, then (after the question on
    # stderr) the running line and the script's output.
    assert out[:2] == ["", f"dfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})"]
    assert out[2:5] == [*CLONE_TITLE, ""]
    assert out[5] == "the values it runs with (NAME=value in front of ./dfr-run changes one):"
    assert shown_values(done.stdout) == [f"REGION={REGION}", "REPLICATOR_ROLE=dfr-host", f"HOST_INSTANCE={INSTANCE}",
                                         "HOST_GROUPS=sg-0aaa1111bbbb2222c", "SOURCE_CLUSTER=app",
                                         "FALLBACK_CLUSTER=app-fallback"]
    creates = out.index(next(line for line in out if line.startswith("it creates:")))
    assert out[creates - 1] == "" and out[-4] == ""
    assert " ".join(out[creates:-4]) == setup_cmd.RUN_SUMMARIES["clone"]
    # Where the output goes, said before it runs, on the terminal only (ADM-29).
    assert out[-3:-1] == ["dfr-run: running dfr-clone.sh (logged to ~/dfr-setup/clone.log)", ""]
    assert out[-1] == f"RAN REGION={REGION} HOST_GROUPS=sg-0aaa1111bbbb2222c"
    assert done.stderr == "Type yes to run dfr-clone.sh: "
    assert logged(home / "dfr-setup" / "clone.log") == out[-1] + "\n"
    assert printed_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []
    assert [c for c in calls(tmp_path) if "StandardOutputContent" in c]          # it fetched


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_gets_the_clone_and_lets_it_preview_and_ask(tmp_path: Path, shell_name: str) -> None:
    """The clone previews and asks itself (G05, its dfr-asks mark): dfr-run asks nothing of its
    own, keeps where the script came from, its line 2 and the values in clone.log, and runs it
    with DFR_TOOLS=6, its screen apart (DFR_SCREEN); without a terminal it is the script that
    says the dry run, not dfr-run."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host(), asks=True))
    done = in_terminal(shell, tmp_path, home, run_command("clone").text, "")
    assert done.returncode == 0, done.stderr
    assert "Type yes" not in done.stdout + done.stderr and "the values it runs with" not in done.stdout
    log = (home / "dfr-setup" / "clone.log").read_text().splitlines()
    assert re.fullmatch(LOG_STAMP, log[0]) and log[1] == f"dfr-run: got dfr-clone.sh from {INSTANCE} ({REGION})"
    assert log[2:5] == [*CLONE_TITLE, ""]
    assert log[5] == "the values it runs with (NAME=value in front of ./dfr-run changes one):"
    assert shown_values("\n".join(log)) == [f"REGION={REGION}", "REPLICATOR_ROLE=dfr-host",
                                            f"HOST_INSTANCE={INSTANCE}", "HOST_GROUPS=sg-0aaa1111bbbb2222c",
                                            "SOURCE_CLUSTER=app", "FALLBACK_CLUSTER=app-fallback"]
    # The script's last line, then dfr-run's, which says when it ended and how (the log only).
    assert log[-2] == (f"RAN REGION={REGION} HOST_GROUPS=sg-0aaa1111bbbb2222c DFR_TOOLS=6 DFR_SCREEN=1 DFR_YES="
                       " DFR_LOCAL=")
    assert re.fullmatch(LOG_ENDED.format(0), log[-1]) and "# ended" not in done.stdout + done.stderr, log
    piped = shell_line(shell, tmp_path, home, run_command("clone", yes=True, local=True).text)
    assert piped.returncode == 0, piped.stderr
    said = (home / "dfr-setup" / "clone.log").read_text().splitlines()[-2:]
    assert said[0].endswith("DFR_TOOLS=6 DFR_SCREEN=1 DFR_YES=1 DFR_LOCAL=1") and "dry run" not in piped.stdout
    assert re.fullmatch(LOG_ENDED.format(0), said[1]) and "# ended" not in piped.stdout + piped.stderr, said


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("typed", ["\n", "y\n", "no\n", "\x04"])              # \x04: Ctrl-D
def test_dfr_run_runs_nothing_without_the_word(tmp_path: Path, shell_name: str, typed: str) -> None:
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = in_terminal(shell, tmp_path, home, run_command("clone").text, typed)
    assert done.returncode == 0, done.stderr
    # Not a dead end (NS17): the copy fetched, and its run line.
    assert done.stdout.splitlines()[-3:] == ["nothing ran: yes was not typed",
                                             "to run this copy later (it is ~/dfr-setup/dfr-clone.sh):",
                                             "    " + run_command("clone", local=True).text]
    assert "RAN" not in done.stdout and not (home / "dfr-setup" / "clone.log").exists()


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_shows_the_values_the_run_uses(tmp_path: Path, shell_name: str) -> None:
    """A value on the run line or exported is the one the script uses: shown as such, not the
    script's default (review Safety 9)."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    line = run_command("clone", env=["HOST_GROUPS=sg-x"]).text
    assert line == "cd ~/dfr-setup && HOST_GROUPS=sg-x ./dfr-run clone"
    done = in_terminal(shell, tmp_path, home, f"export REGION=us-west-2 && {line}", "yes\n")
    assert done.returncode == 0, done.stderr
    values = shown_values(done.stdout)
    assert "HOST_GROUPS=sg-x   (set by you)" in values and "REGION=us-west-2   (set by you)" in values
    assert "SOURCE_CLUSTER=app" in values
    assert done.stdout.splitlines()[-1] == "RAN REGION=us-west-2 HOST_GROUPS=sg-x"


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_without_a_terminal_runs_nothing_and_names_the_confirmed_command(tmp_path: Path,
                                                                                 shell_name: str) -> None:
    """S5: the values and the summary, dry run, the command with --yes, exit 2."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    done = shell_line(shell, tmp_path, home, run_command("clone").text)
    assert done.returncode == 2, done.stderr
    out = done.stdout.splitlines()
    assert out[-4:] == ["dry run: nothing ran", "", "next: run dfr-clone.sh, confirmed:",
                        "    " + run_command("clone", yes=True).text]
    assert "RAN" not in done.stdout and not (home / "dfr-setup" / "clone.log").exists()
    assert shown_values(done.stdout) and done.stderr == ""
    assert rendered_problems(done.stdout, here="admin shell") == []
    yes = shell_line(shell, tmp_path, home, run_command("clone", yes=True).text)
    assert yes.returncode == 0, yes.stderr
    assert yes.stdout.splitlines()[-1].startswith("RAN ") and "Type yes" not in yes.stderr


@pytest.mark.parametrize("shell_name", SHELLS)
def test_the_confirmed_command_runs_what_the_dry_run_showed(tmp_path: Path, shell_name: str) -> None:
    """The dry run's confirmed command carries the values set by you (a run line's are gone once
    it is pasted elsewhere) and --local (the copy shown, not a new fetch): pasted, it runs with the
    values shown."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(ran_marker(clone_from_host()))
    line = run_command("clone", env=["HOST_GROUPS=sg-x sg-y"]).text
    done = shell_line(shell, tmp_path, home, line, env={"REGION": "r9"})
    assert done.returncode == 2, done.stderr
    # Quoted, so that the line pastes in front of ./dfr-run as it is (V2 of 2026-12-08).
    assert "HOST_GROUPS='sg-x sg-y'   (set by you)" in shown_values(done.stdout)
    confirmed = _joined(done.stdout.splitlines())[-1]
    assert confirmed == r"cd ~/dfr-setup && REGION=r9 HOST_GROUPS=sg-x\ sg-y ./dfr-run clone --yes"
    assert rendered_problems(done.stdout, here="admin shell") == []
    pasted = shell_line(shell, tmp_path, home, confirmed)                          # a shell without them
    assert pasted.returncode == 0, pasted.stderr
    assert pasted.stdout.splitlines()[-1] == "RAN REGION=r9 HOST_GROUPS=sg-x sg-y"
    local = shell_line(shell, tmp_path, home, run_command("clone", local=True).text)
    assert local.returncode == 2 and _joined(local.stdout.splitlines())[-1] == run_command(
        "clone", yes=True, local=True).text


def test_the_stream_s_delete_failed_is_shown_and_kept(tmp_path: Path) -> None:
    """DELETE_FAILED=yes deletes the FAILED streams: dfr-run shows it among the values, set by
    you, and the confirmed command keeps it."""
    from dsql_fallback_replicator.cli import setup_forms

    home = install(tmp_path)
    (tmp_path / "host-out").write_text(setup_forms.render_stream(clone_config(), SERVICE_CONFIG, role=None))
    done = shell_line(shell_or_skip("bash"), tmp_path, home, run_command("stream", env=["DELETE_FAILED=yes"]).text)
    assert done.returncode == 2, done.stderr
    assert shown_values(done.stdout)[2:4] == ["CDC_ROLE=''", "DELETE_FAILED=yes   (set by you)"]   # V2
    assert _joined(done.stdout.splitlines())[-1] == run_command("stream", env=["DELETE_FAILED=yes"], yes=True).text
    plain = shell_line(shell_or_skip("bash"), tmp_path, home, run_command("stream").text)
    assert "DELETE_FAILED=''" in shown_values(plain.stdout)
    assert _joined(plain.stdout.splitlines())[-1] == run_command("stream", yes=True).text


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_local_runs_the_copy_already_fetched(tmp_path: Path, shell_name: str) -> None:
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (home / "dfr-setup" / "dfr-clone.sh").write_text(ran_marker(clone_from_host()))
    done = in_terminal(shell, tmp_path, home, run_command("clone", local=True).text, "yes\n")
    assert done.returncode == 0, done.stderr
    assert calls(tmp_path) == []                                        # no Session Manager
    blank, first = done.stdout.splitlines()[:2]
    assert blank == "" and re.fullmatch(r"dfr-run: dfr-clone\.sh, the copy fetched at \d\d:\d\d UTC", first), first
    assert done.stdout.splitlines()[-1].startswith("RAN ")


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_fetch_that_fails_runs_nothing_and_says_why_once(tmp_path: Path, shell_name: str) -> None:
    """A fetch that failed is dfr-fetch's one screen (the 2026-12-19 retest, problems 17, 29 and
    71): line 1 in plain words with its lead, one tagged next: with the line that runs it again
    (dfr-run's through dfr-run, which adds nothing: no "nothing ran", no offer of the copy fetched
    before), details: when AWS's answer is what to read. AWS's raw error is not shown."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    # The AWS CLI writes its error between two newlines of its own (awscli.errorformat.write_error).
    expired = ('"ssm send-command"*) printf "\\nAn error occurred (ExpiredTokenException) when calling the '
               'SendCommand operation: expired\\n" >&2; exit 254;;')
    # Session Manager refused the call (dfr-fetch's exit 3, ADM-17 and ADM-18): renew, since AWS
    # said the credentials expired (RENEW, the review of K5). A copy fetched before would fail the
    # same way: never offered.
    refused = _fail_screen(EXPIRED_SAID, RENEW_NEXT, "./dfr-run clone")
    done = shell_line(shell, tmp_path, home, run_command("clone").text, [expired])
    assert done.returncode == 1 and done.stdout == ""
    assert done.stderr.splitlines() == refused
    earlier = ran_marker(clone_from_host())
    (home / "dfr-setup" / "dfr-clone.sh").write_text(earlier)
    done = shell_line(shell, tmp_path, home, run_command("clone").text, [expired])
    assert done.returncode == 1 and done.stdout == "" and done.stderr.splitlines() == refused
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier
    assert printed_problems(done.stderr) == [] and rendered_problems(done.stderr, here="admin shell") == []
    # dfr-fetch alone: the same, with its own run line, and its exit 3.
    alone = shell_line(shell, tmp_path, home, fetch_command("clone").text, [expired])
    assert alone.returncode == 3 and alone.stderr.splitlines() == _fail_screen(EXPIRED_SAID, RENEW_NEXT)
    # Another refusal (AccessDenied) whose answer names no action: not renew, which would not help,
    # but AWS's answer to read, as before the action was named. A grep that finds no action
    # (pipefail) does not end dfr-fetch before it says so.
    unnamed = ('"ssm get-command-invocation"*) printf "\\nAn error occurred (AccessDeniedException) when calling'
               ' the GetCommandInvocation operation: no\\n" >&2; exit 254;;')
    alone = shell_line(shell, tmp_path, home, fetch_command("clone").text, [unnamed])
    assert alone.returncode == 3 and alone.stderr.splitlines() == _fail_screen(
        "error: Session Manager refused the call (AccessDeniedException)", "fix what the log shows, then run it again",
        details=FETCH_ERR)
    assert "AccessDeniedException) when calling" in (home / "dfr-setup" / "dfr-fetch.err").read_text()
    # IAM denied the call and AWS named the action (the retest of 2026-12-23): line 1 names it, as
    # the scripts' end does, next: says what fixes it, and AWS's answer stays whole in the file
    # details: names (whose policy denies it). The send-command; its read once the host has printed
    # the script; a profile's role the AWS CLI could not assume, whatever the call. Exit 3 alone,
    # 1 through dfr-run, with dfr-run's line.
    for call, action, code in (("send-command", "ssm:SendCommand", "AccessDeniedException"),
                               ("get-command-invocation", "ssm:GetCommandInvocation", "AccessDeniedException"),
                               ("send-command", "sts:AssumeRole", "AccessDenied")):
        arm = f'"ssm {call}"*) {denied(action, code)};;'
        alone = shell_line(shell, tmp_path, home, fetch_command("clone").text, [arm])
        assert alone.returncode == 3 and alone.stdout == ""
        assert alone.stderr.splitlines() == _fail_screen(f"error: {action} denied", DENIED_NEXT, details=FETCH_ERR)
        answer = denied(action, code).split('echo "', 1)[1].split('" >&2', 1)[0]
        assert (home / "dfr-setup" / "dfr-fetch.err").read_text() == answer + "\n"
        ran = shell_line(shell, tmp_path, home, run_command("clone").text, [arm])
        assert ran.returncode == 1 and ran.stdout == ""
        assert ran.stderr.splitlines() == _fail_screen(f"error: {action} denied", DENIED_NEXT, "./dfr-run clone",
                                                       details=FETCH_ERR)
        assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier
        for screen in (alone.stderr, ran.stderr):
            assert printed_problems(screen) == [] and rendered_problems(screen, here="admin shell") == []
    # A host that printed an incomplete script (and no error): nothing saved, nothing ran, the
    # line again; the copy fetched before is kept, not offered.
    (tmp_path / "host-out").write_text(earlier[:500])
    done = shell_line(shell, tmp_path, home, run_command("clone").text)
    assert done.returncode == 1 and "RAN" not in done.stdout
    assert done.stderr.splitlines() == _fail_screen(CUT, "run it again", "./dfr-run clone")
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier


# What the host's command's state reads once the waiter gave up (GetCommandInvocation's Status,
# asked only then), and the waiter that gave up (about 1m 40s: botocore's 20 tries 5 s apart).
def _state(status: str) -> list[str]:
    return [f'*"--query Status"*) echo {status};;', WAIT_TIMEOUT]


WAITED_FOR = setup_cmd.SSM_WAITER


def _parts(text: str) -> list[str]:
    """``text``'s sections, between its blank lines, each without its newlines at either end."""
    return [part.strip("\n") for part in text.split("\n\n") if part.strip("\n")]

# Line 1 and next: per state (the 2026-12-19 retest, problems 17 and 29): one wording per state
# for dfr-fetch and dfr-run alike (A-S2 of batch A's review); Undeliverable, a managed node that
# does not exist or does not respond, is Pending's cause (UX-8).
NO_ANSWER = ("error: the host does not answer (stopped, or its SSM agent is offline)", "once the host answers, run it again")
STATE_SAID = {"Pending": NO_ANSWER, "Delayed": NO_ANSWER, "Undeliverable": NO_ANSWER,
              "InProgress": (f"error: the host did not finish the script in {WAITED_FOR}", "run it again")}


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("status", sorted(STATE_SAID))
def test_dfr_fetch_says_the_host_s_state_when_no_whole_copy_came(tmp_path: Path, shell_name: str,
                                                                 status: str) -> None:
    """The benchmark review of 2026-12-09, rank 12 (1): the host's agent offline (Pending, Delayed)
    or dfr setup still at work (InProgress) when the waiter gave up read "came incomplete: nothing
    saved; the host's error is above", with no error above it. Now the state, read once (Status),
    on line 1, and the line again under next:; exit 1, nothing saved, the copy fetched before kept.
    Through dfr-run the same screen with dfr-run's line, whether or not a copy is here (the
    2026-12-19 retest: no "nothing ran", no offer of the copy fetched before)."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    earlier = f"main() {{\n  echo earlier\n}}\n{SCRIPT_END}\n"
    (home / "dfr-setup" / "dfr-clone.sh").write_text(earlier)
    # What the host printed so far: nothing while Pending, part of the script while InProgress.
    (tmp_path / "host-out").write_text(clone_from_host()[:3000] if status == "InProgress" else "")
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text, _state(status))
    assert done.returncode == 1 and done.stdout == ""
    assert done.stderr.splitlines() == _fail_screen(*STATE_SAID[status])
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier
    assert len([c for c in calls(tmp_path) if "--query Status" in c]) == 1
    assert printed_problems(done.stderr) == [] and rendered_problems(done.stderr, here="admin shell") == []
    for copy in (True, False):
        if not copy:
            (home / "dfr-setup" / "dfr-clone.sh").unlink()
        ran = shell_line(shell, tmp_path, home, run_command("clone").text, _state(status))
        assert ran.returncode == 1 and ran.stdout == ""
        assert ran.stderr.splitlines() == _fail_screen(*STATE_SAID[status], "./dfr-run clone")
        assert rendered_problems(ran.stderr, here="admin shell") == []
    assert not (home / "dfr-setup" / "dfr-clone.sh").exists()


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("error", ["", "error: target.clone_of is not set\n"])
def test_a_copy_that_came_incomplete_names_the_host_s_error_only_when_it_wrote_one(
        tmp_path: Path, shell_name: str, error: str) -> None:
    """Any other state (Success, Failed, TimedOut: the waiter's end) with no whole copy: the host's
    error as it printed it, when it wrote one (its own line 1 and next:, which stand: running it
    again fails the same way), else CUT with the line again (the 2026-12-19 retest); exit 1, and
    dfr-run adds nothing (A-S2, UX-1 of batch A's review)."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(clone_from_host()[:3000])
    (tmp_path / "host-err").write_text(error)
    for status in ("Success", "Failed", "TimedOut"):
        done = shell_line(shell, tmp_path, home, fetch_command("clone").text, [f'*"--query Status"*) echo {status};;'])
        assert done.returncode == 1 and done.stdout == ""
        assert done.stderr.splitlines() == (["error: target.clone_of is not set"] if error
                                            else _fail_screen(CUT, "run it again"))
    ran = shell_line(shell, tmp_path, home, run_command("clone").text)
    assert ran.returncode == 1
    assert ran.stderr.splitlines() == (["error: target.clone_of is not set"] if error
                                       else _fail_screen(CUT, "run it again", "./dfr-run clone"))
    # A whole copy: Status is not asked (one call less on the way that works).
    (tmp_path / "host-out").write_text(clone_from_host())
    (tmp_path / "calls").unlink()
    assert shell_line(shell, tmp_path, home, fetch_command("clone").text).returncode == 0
    assert calls(tmp_path) and not [c for c in calls(tmp_path) if "--query Status" in c]


# A send-command AWS refused for the shell's clock (more than 5 minutes off): its two forms.
CLOCK_ERRORS = ["Signature expired: 20261211T094100Z is now earlier than 20261211T094600Z (20261211T095100Z - 5 min.)",
                "Signature not yet current: 20261211T100000Z is still later than 20261211T095500Z (20261211T095000Z +"
                " 5 min.)"]


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("why", CLOCK_ERRORS)
def test_dfr_fetch_names_a_clock_aws_refuses(tmp_path: Path, shell_name: str, why: str) -> None:
    """The benchmark review of 2026-12-09, rank 12 (3): "Signature expired" was "fix the error
    above". Now a refusal of the clock, with the time it reads, and its next: to set it right (exit
    3, as any refusal); through dfr-run the same with dfr-run's line (exit 1). The host was never
    asked: line 1 names the clock (UX-7, A-C3 of batch A's review), in the scripts' words."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    skewed = (f'"ssm send-command"*) printf "\\nAn error occurred (InvalidSignatureException) when calling the '
              f'SendCommand operation: {why}\\n" >&2; exit 254;;')
    clock = r"refused: this shell's clock is off \(it reads \d\d:\d\d UTC\)"
    advice = "next: [admin shell] set this shell's clock right, then run it again:"
    alone = shell_line(shell, tmp_path, home, fetch_command("clone").text, [skewed])
    assert alone.returncode == 3 and alone.stdout == ""
    said = alone.stderr.splitlines()
    assert re.fullmatch(clock, said[0]) and said[1:] == ["", advice, "    " + fetch_command("clone").text], said
    ran = shell_line(shell, tmp_path, home, run_command("clone").text, [skewed])
    said = ran.stderr.splitlines()
    assert ran.returncode == 1 and re.fullmatch(clock, said[0]) and said[1:] == ["", advice, "    " + run_command("clone").text]
    assert printed_problems(alone.stderr + ran.stderr) == []
    # Expired credentials keep their own advice.
    expired = ('"ssm send-command"*) printf "\\nAn error occurred (ExpiredTokenException) when calling the '
               'SendCommand operation: expired\\n" >&2; exit 254;;')
    renewed = shell_line(shell, tmp_path, home, fetch_command("clone").text, [expired])
    assert renewed.stderr.splitlines() == _fail_screen(EXPIRED_SAID, RENEW_NEXT) and "clock" not in renewed.stderr


@pytest.mark.parametrize("shell_name", SHELLS)
def test_teardown_asks_nothing_itself_and_yes_passes_teardown_yes(tmp_path: Path, shell_name: str) -> None:
    """D38: the teardown script asks its own word; dfr-run asks nothing for it, and --yes is its
    TEARDOWN=yes."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(
        'REGION="${REGION:-ap-northeast-2}"\nmain() {\n  echo "TEARDOWN=${TEARDOWN:-}"\n}\n' + SCRIPT_END + "\n")
    asked = shell_line(shell, tmp_path, home, run_command("teardown").text)
    assert asked.returncode == 0, asked.stderr
    out = asked.stdout.splitlines()
    assert out[-5:] == [setup_cmd.RUN_SUMMARIES["teardown"], "",
                        "dfr-run: running dfr-teardown.sh (logged to ~/dfr-setup/teardown.log)", "",
                        "TEARDOWN="] and "Type yes" not in asked.stderr
    yes = shell_line(shell, tmp_path, home, run_command("teardown", yes=True).text)
    assert yes.returncode == 0, yes.stderr
    assert yes.stdout.splitlines()[-1] == "TEARDOWN=yes"


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_keeps_the_script_s_exit_status_and_its_log(tmp_path: Path, shell_name: str) -> None:
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (home / "dfr-setup" / "dfr-clone.sh").write_text(
        f'main() {{\n  echo "ran with $AWS_DEFAULT_OUTPUT"; echo "on stderr" >&2; exit 3\n}}\n{SCRIPT_END}\n')
    line = run_command("clone", yes=True, local=True).text
    done = shell_line(shell, tmp_path, home, line)
    assert done.returncode == 3                                       # the script's, not tee's
    assert logged(home / "dfr-setup" / "clone.log") == "ran with json\non stderr\n"
    assert done.stdout.endswith("ran with json\non stderr\n")
    (home / "dfr-setup" / "dfr-clone.sh").write_text(f"main() {{\n  echo fine\n}}\n{SCRIPT_END}\n")
    again = shell_line(shell, tmp_path, home, line)
    assert again.returncode == 0
    # The second run goes after the first, a blank line apart, each after its stamp line (qw18 of
    # the benchmark review of 2026-12-09); the screen shows the script's output only.
    log = (home / "dfr-setup" / "clone.log").read_text()
    assert re.fullmatch(f"{LOG_STAMP}\nran with json\non stderr\n\n{LOG_STAMP}\nfine\n", log), log
    assert "# ./dfr-run" not in again.stdout + again.stderr and again.stdout.endswith("\n\nfine\n")


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_refuses_a_missing_or_cut_script(tmp_path: Path, shell_name: str) -> None:
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    line = run_command("clone", local=True, yes=True).text
    done = shell_line(shell, tmp_path, home, line)
    assert done.returncode == 1 and done.stderr.splitlines() == [
        "", "dfr-clone.sh is not here: nothing ran; to get it and run it:", "    " + run_command("clone").text]
    for cut in ("", "set -euo pipefail\nmain() {\n  echo ran\n"):
        (home / "dfr-setup" / "dfr-clone.sh").write_text(cut)
        done = shell_line(shell, tmp_path, home, line)
        assert done.returncode == 1 and "ran" not in done.stdout.split()
        assert done.stderr.splitlines() == ["", "dfr-clone.sh is incomplete: nothing ran; to get it and run it:",
                                            "    " + run_command("clone").text]
        assert not (home / "dfr-setup" / "clone.log").exists()
    assert problems([run_command("clone")], here="admin shell") == []


def test_dfr_run_names_a_rehearsal_s_fetcher(tmp_path: Path) -> None:
    home = install(tmp_path, LONG)
    (tmp_path / "host-out").write_text(f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell_or_skip("bash"), tmp_path, home, run_command("teardown", LONG).text)
    assert done.returncode == 0, done.stderr
    assert host_command(home) == f"sudo -u dfr {BINARY} {LONG} setup teardown --packed"
    assert done.stdout.splitlines()[-1] == "ran"
    assert (home / "dfr-setup" / runnable.script_names("teardown", LONG)[0]).exists()


def _joined(lines: Sequence[str]) -> list[str]:
    """The printed commands, each wrapped one joined back into one line."""
    commands, current = [], []
    for line in lines:
        if not line.startswith("    "):
            continue
        current.append(line.strip().removesuffix(" \\"))
        if not line.endswith(" \\"):
            commands.append(" ".join(current))
            current = []
    return commands


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_long_name_s_commands_are_wrapped_and_run_as_printed(tmp_path: Path, shell_name: str) -> None:
    """A rehearsal's long name made dfr-fetch's run line and dfr-run's fetch line 85 and 87
    columns: wrapped with a backslash, as pasted they run what they say (H15)."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, LONGER)
    (tmp_path / "host-out").write_text(f"main() {{\n  echo ran\n}}\n{SCRIPT_END}\n")
    fetched = shell_line(shell, tmp_path, home, fetch_command("teardown", LONGER).text)
    assert fetched.returncode == 0, fetched.stderr
    shown = fetched.stdout.splitlines()
    assert max(len(line) for line in shown if " " in line.strip()) <= 76 and wrap_problems(fetched.stdout) == []
    name = runnable.script_names("teardown", LONGER)[0]
    assert _joined(shown) == [f"less ~/dfr-setup/{name}", run_command("teardown", LONGER, local=True).text]
    pasted = "".join(f"  {line}\n" for line in shown if line.startswith("    ") and "less" not in line
                     and not line.strip().startswith("~/"))
    ran = subprocess.run([shell, "-s"], input=pasted, capture_output=True, text=True, timeout=60,
                         env={**os.environ, "HOME": str(home)})
    assert ran.stdout.splitlines()[-1] == "ran", ran.stderr
    (home / "dfr-setup" / name).unlink()
    missing = shell_line(shell, tmp_path, home, run_command("teardown", LONGER, local=True).text)
    assert missing.returncode == 1 and printed_problems(missing.stderr) == [] and wrap_problems(missing.stderr) == []
    assert _joined(missing.stderr.splitlines()) == [run_command("teardown", LONGER).text]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_takes_the_script_the_bootstrap_saved(tmp_path: Path, shell_name: str) -> None:
    """The first preparation is saved with aws ... --output text > dfr-prepare.sh, which ends it
    with a blank line after dfr-end: ./dfr-run prepare --local runs it all the same."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (home / "dfr-setup" / "dfr-prepare.sh").write_text(f"main() {{\n  echo again\n}}\n{SCRIPT_END}\n\n")
    done = shell_line(shell, tmp_path, home, run_command("prepare", local=True, yes=True).text)
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines()[-1] == "again" and done.stderr == ""
    assert logged(home / "dfr-setup" / "prepare.log") == "again\n"


SETUP_NOTE = "note: ./dfr-run setup is now ./dfr-run prepare"


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_setup_the_old_name_runs_its_own_files_with_a_note(tmp_path: Path, shell_name: str) -> None:
    """S7: ./dfr-run setup, the preparation's name before the 2026-12-07 hands-on test, runs
    dfr-setup.sh into setup.log, as an earlier bootstrap block saved it (a dfr-prepare.sh beside it
    is not touched), and says the new name once on stderr; with a fetch it gets dfr-setup.sh from
    dfr setup alone. A rehearsal's old name names its own new one."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    directory = home / "dfr-setup"
    (directory / "dfr-setup.sh").write_text(f"main() {{\n  echo old copy\n}}\n{SCRIPT_END}\n\n")
    (directory / "dfr-prepare.sh").write_text(f"main() {{\n  echo new copy\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run setup --yes --local")
    assert done.returncode == 0, done.stderr
    # The note apart from the typed command, as the rest of dfr-run's screen (R-B 1, PASTE-5).
    assert done.stderr.splitlines() == ["", SETUP_NOTE]
    assert done.stdout.splitlines()[-1] == "old copy"
    assert logged(directory / "setup.log") == "old copy\n" and not (directory / "prepare.log").exists()
    # Without --local it gets the script again, under its own name, from dfr setup alone.
    (tmp_path / "host-out").write_text(f"main() {{\n  echo fetched\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run setup --yes")
    assert done.returncode == 0, done.stderr
    assert host_command(home) == "/usr/local/bin/dfr setup --packed" and done.stderr.splitlines() == ["", SETUP_NOTE]
    assert done.stdout.splitlines()[-1] == "fetched" and "fetched" in (directory / "dfr-setup.sh").read_text()
    assert (directory / "dfr-prepare.sh").read_text().count("new copy") == 1
    # Without a terminal: the dry run's confirmed command runs the same copy, by the same name.
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run setup --local")
    assert done.returncode == 2 and done.stderr.splitlines() == ["", SETUP_NOTE]
    assert done.stdout.splitlines()[-4:] == ["dry run: nothing ran", "", "next: run dfr-setup.sh, confirmed:",
                                             "    cd ~/dfr-setup && ./dfr-run setup --yes --local"]
    (directory / "dfr-setup-rehearsal.sh").write_text(f"main() {{\n  echo rehearsal\n}}\n{SCRIPT_END}\n")
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run setup-rehearsal --yes --local")
    assert done.returncode == 0, done.stderr
    assert done.stderr.splitlines() == ["", "note: ./dfr-run setup-rehearsal is now ./dfr-run prepare-rehearsal"]
    assert logged(directory / "setup-rehearsal.log") == "rehearsal\n"
    for text in (done.stdout, done.stderr):
        assert printed_problems(text) == [] and wrap_problems(text) == [], text
    # The new name and the other forms say no note.
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run prepare --yes --local")
    assert done.returncode == 0 and done.stderr == "" and done.stdout.splitlines()[-1] == "new copy"


# The bootstrap block of the release before the 2026-12-07 rename (getting started, step 3), filled in.
EARLIER_BLOCK = [
    "mkdir -p ~/dfr-setup && cd ~/dfr-setup",
    f"I={INSTANCE} R={REGION}",
    "C=$(aws ssm send-command --region $R --instance-ids $I \\",
    "  --document-name AWS-RunShellScript \\",
    "  --parameters 'commands=[\"/usr/local/bin/dfr setup\"]' \\",
    "  --query Command.CommandId --output text)",
    "aws ssm wait command-executed --region $R --command-id $C \\",
    "  --instance-id $I",
    "aws ssm get-command-invocation --region $R --command-id $C \\",
    "  --instance-id $I --query StandardOutputContent \\",
    "  --output text > dfr-setup.sh",
    "aws ssm get-command-invocation --region $R --command-id $C \\",
    "  --instance-id $I --query StandardErrorContent \\",
    "  --output text --no-cli-pager",
    "grep -q 'dfr-end$' dfr-setup.sh || echo \"dfr-setup.sh is incomplete\"",
    "DFR_TOOLS_ONLY=yes bash dfr-setup.sh && ./dfr-run setup --local",
]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_an_earlier_bootstrap_block_still_works_against_this_host(tmp_path: Path, shell_name: str) -> None:
    """The block of the release before the 2026-12-07 rename, as an older guide, a note or the
    shell's history has it, pasted against this version's host: it saves dfr-setup.sh, writes this
    version's tools from it, and its last line's ./dfr-run setup --local finds that copy and runs
    it: without a terminal, the dry run, whose confirmed command runs that copy under the name it
    was run with (DFR_NAME), setup (exit 2)."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    home.mkdir()
    # What the host prints for dfr setup (the bootstrap's form, not the tools'): its tools step says
    # nothing on the screen (G03, G04), so the screen starts at the dry run.
    (tmp_path / "host-out").write_text(setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                            instance_id=INSTANCE, tools_line=False))
    done = paste(shell, tmp_path, home, EARLIER_BLOCK)
    out = [line for line in done.stdout.splitlines() if line]
    assert out[-1] == "status 2", done.stdout + done.stderr
    directory = home / "dfr-setup"
    assert (directory / "dfr-run").read_text().splitlines()[1] == f"# dfr-tools {TOOLS_VERSION}"
    assert (directory / "dfr-fetch").read_text() == setup_cmd.fetch_script(INSTANCE, REGION, SERVICE_CONFIG)
    [send] = [call for call in calls(tmp_path) if call.startswith("ssm send-command")]       # one fetch
    assert 'commands=["/usr/local/bin/dfr setup"]' in send
    assert out[0] == "dry run: nothing changed (no terminal to ask in)", out
    assert "written in ~/dfr-setup" not in done.stdout
    assert out[-3:-1] == ["next: [admin shell] create them in ap-northeast-2, account 111122223333:",
                          "    cd ~/dfr-setup && ./dfr-run setup --yes --local"]
    log = (directory / "setup.log").read_text()
    assert re.search(r"(?m)^dfr-run: dfr-setup\.sh, the copy fetched at \d\d:\d\d UTC$", log), log
    assert SETUP_NOTE in done.stderr.splitlines()
    assert sorted(p.name for p in directory.glob("dfr-*.sh")) == ["dfr-setup.sh"]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_passes_the_line_s_values_on(tmp_path: Path, shell_name: str) -> None:
    """TEARDOWN=yes (the teardown script's answer without a terminal) and CUTOVER_AT reach the
    script, from zsh and from bash."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    for form, env, name in (("teardown", ["TEARDOWN=yes"], "TEARDOWN"),
                            ("clone", ["CUTOVER_AT=2026-12-01T04:59:00Z"], "CUTOVER_AT")):
        script = runnable.script_names(form, None)[0]
        (home / "dfr-setup" / script).write_text(f'main() {{\n  echo "${{{name}:-}}"\n}}\n{SCRIPT_END}\n')
        line = run_command(form, env=env, yes=form != "teardown", local=True).text
        done = shell_line(shell, tmp_path, home, line)
        assert done.returncode == 0, done.stderr
        assert done.stdout.splitlines()[-1] == env[0].split("=", 1)[1]


# NAME is FORM or FORM-STEM: a FORM that is not one word of lower-case ASCII letters, two names, a
# / anywhere, an option alone, a NAME that starts with -, a FORM longer than FORM_MAX or one of
# NOT_FETCHED (alone or with a stem). A FORM of lower-case letters it does not know (bogus, init
# --yes) is a form a newer host may have: test_dfr_run_runs_a_form_it_does_not_know.
MALFORMED_NAMES = ["", "clone stream", "../dfr-clone", "/tmp/x", "--yes", "--local", "-clone", "CLONE", "Access",
                   "access2", "Access-rehearsal", "access2-rehearsal", "acc_ess", "accéss", "access-a/b",
                   "'access stream'", "''", "--yes --local", TOO_LONG, f"{TOO_LONG}-rehearsal",
                   *setup_cmd.NOT_FETCHED, *(f"{word}-rehearsal" for word in setup_cmd.NOT_FETCHED), "tools --yes"]


@pytest.mark.parametrize("words", MALFORMED_NAMES)
@pytest.mark.parametrize("locale", LOCALES)
def test_dfr_run_gives_its_usage_for_anything_else(tmp_path: Path, words: str, locale: str) -> None:
    home = install(tmp_path)
    done = shell_line(shell_or_skip("bash"), tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {words}".rstrip(),
                      env={"LC_ALL": locale})
    assert done.returncode == 2 and done.stdout == ""
    assert re.sub(r"\s+", " ", done.stderr).strip() == (
        f"usage: ./dfr-run NAME [--yes] [--local], which runs dfr-NAME.sh: {setup_cmd._LISTED}")
    assert calls(tmp_path) == []


# --------------------------------------------------------------------------- the preparation script writes them


def test_the_preparation_script_writes_them_before_its_first_aws_call(tmp_path: Path) -> None:
    """A preparation that stops at its first step (an expired token) still leaves them."""
    first = ('"kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2") '
             'if [ -x "$HOME/dfr-setup/dfr-fetch" ] && [ -x "$HOME/dfr-setup/dfr-run" ]; then touch written-first; fi; '
             'echo "An error occurred (ExpiredToken) when calling the Describe operation: no" >&2; exit 254;;')
    script = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    ran = run_script(script, tmp_path, [first], name="dfr-prepare.sh")
    assert ran.code == 1 and len(ran.calls) == 1 and (tmp_path / "written-first").exists()
    directory = tmp_path / "home" / "dfr-setup"
    assert (directory / "dfr-fetch").read_text() == setup_cmd.fetch_script(INSTANCE, REGION, SERVICE_CONFIG)
    assert (directory / "dfr-run").read_text() == setup_cmd.run_script()
    assert all((directory / name).stat().st_mode & 0o777 == 0o755 for name in ("dfr-fetch", "dfr-run"))
    assert sorted(p.name for p in directory.iterdir()) == ["dfr-fetch", "dfr-run"]      # no .new left


@pytest.mark.parametrize("family", [False, True])
def test_tools_only_writes_them_and_nothing_else(tmp_path: Path, family: bool) -> None:
    """DFR_TOOLS_ONLY=yes (S24, S35): the tools, before the guards and any AWS call, then the script
    ends; an RDS for MySQL family left to fill in is no reason to refuse it."""
    cfg = (clone_config(clone_of=None, platform="rds", host="app-fallback.abc.ap-northeast-2.rds.amazonaws.com")
           if family else clone_config())
    script = setup_cmd.render_cli(cfg, SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    assert ("PARAMETER_GROUP_FAMILY" in script) == family
    ran = run_script(script, tmp_path, name="dfr-prepare.sh", env={"DFR_TOOLS_ONLY": "yes"})
    assert (ran.code, ran.calls, ran.err) == (0, [], "")
    assert ran.out == "dfr-fetch and dfr-run written in ~/dfr-setup\n"
    directory = tmp_path / "home" / "dfr-setup"
    # The line goes into the preparation's log too, with its time: its first line (G04).
    assert sorted(p.name for p in directory.iterdir()) == ["dfr-fetch", "dfr-run", "prepare.log"]
    assert re.fullmatch(r"dfr-fetch and dfr-run written in ~/dfr-setup \(\d\d:\d\d UTC\)\n",
                        (directory / "prepare.log").read_text())
    assert (directory / "dfr-run").read_text() == setup_cmd.run_script()


def test_a_rehearsal_s_preparation_script_writes_its_own_fetcher() -> None:
    """On the host, a rehearsal's file names its fetcher (dfr-fetch-<stem>) and the file it asks for."""
    script = setup_cmd.render_cli(clone_config(), REHEARSAL, role="dfr-host", instance_id=INSTANCE)
    assert setup_cmd.fetch_script(INSTANCE, REGION, REHEARSAL) in script
    assert "put dfr-fetch-rehearsal <<'DFR_SCRIPT'" in script and "./dfr-run clone-rehearsal" in script


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_prepare_survives_the_script_rewriting_dfr_run(tmp_path: Path, shell_name: str) -> None:
    """./dfr-run prepare runs the script that writes dfr-run again: a bash script rewritten in place
    under the running one would go on at the old offset in the new file."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    directory = home / "dfr-setup"
    older = setup_cmd.run_script().replace("set -euo pipefail\n", "set -euo pipefail\n" + "# an older one\n" * 40)
    (directory / "dfr-run").write_text(older)
    script = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    (directory / "dfr-prepare.sh").write_text(script)
    stub = tmp_path / "account"
    stub.mkdir()
    arms = "".join(f"  {arm}\n" for arm in PREPARE)
    (stub / "aws").write_text(f'#!/bin/sh\ncase "$*" in\n{arms}'
                              "  *KeyId*) echo None;;\n  *) ;;\nesac\n")
    (stub / "aws").chmod(0o755)
    done = subprocess.run([shell, "-c", run_command("prepare", local=True, yes=True).text], capture_output=True,
                          text=True, timeout=120,
                          env={**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}"})
    assert done.returncode == 0, done.stdout + done.stderr
    assert done.stdout.splitlines()[-2:] == ["next: [admin shell] once the migration's replication has stopped:",
                                             "    cd ~/dfr-setup && ./dfr-run clone"], done.stdout
    assert "command not found" not in done.stdout + logged(directory / "prepare.log")
    assert (directory / "dfr-run").read_text() == setup_cmd.run_script()
    # The screen is the preview, line 1 and next: (G04); the log has the run, its steps and its end.
    log, ended = logged(directory / "prepare.log").rstrip("\n").rsplit("\n", 1)
    assert "\ndfr-prepare.sh: AWS preparation of DSQL cluster " in log and "  ✓ the CDC stream " in log
    assert (log + "\n").endswith(done.stdout[done.stdout.index("done: 5 AWS resources are "):])
    assert re.fullmatch(LOG_ENDED.format(0), ended), ended


# --------------------------------------------------------------------------- the forms named in src


def _named_forms() -> list[tuple[str, str]]:
    """Every literal form of a fetch_command or run_command call in src."""
    found = []
    for path in sorted(Path(setup_cmd.__file__).parents[1].rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) in (
                    "fetch_command", "run_command") and node.args and isinstance(node.args[0], ast.Constant):
                found.append((path.name, node.args[0].value))
    return found


def test_every_form_src_names_is_one_dfr_fetch_takes() -> None:
    """FE10: a printed ./dfr-fetch stream must not get the usage."""
    named = _named_forms()
    assert {form for _, form in named} >= {"prepare", "clone", "stream"}, named
    script = setup_cmd.fetch_script(INSTANCE, REGION)
    [arm] = [line for line in script.splitlines() if line.endswith(") FORM=$1;;")]
    taken = {word.removeprefix("1:") for word in arm.strip().removesuffix(") FORM=$1;;").split("|")}
    assert taken == set(FETCH_FORMS) | set(FETCH_ALIASES)
    # Then, in this order, the usage for anything but lower-case ASCII letters (spelled out: no
    # range, which is the locale's in some bash) and for dfr setup's words that are no admin-shell
    # script, and any other word of at most FORM_MAX letters as a form a newer host may have (the
    # no-clone spec's Q2, b); the usage once no arm gave FORM.
    lines = script.splitlines()
    start = lines.index(arm)
    usage = "|".join(f"1:{word}" for word in (f"*[!{string.ascii_lowercase}]*", *setup_cmd.NOT_FETCHED))
    assert lines[start - 1] == "FORM='' NEW_FORM=''; case $#:${1-} in"
    assert lines[start + 1:start + 4] == [f"  {usage}) ;;", f"  1:?*) ((${{#1}} > {setup_cmd.FORM_MAX})) || FORM=$1 NEW_FORM=1;;",
                                          "esac"]
    assert lines[start + 4].startswith("[[ $FORM ]] || { say $'\\n'\"usage: ")
    # dfr-run's: a summary for each form and alias, then the same two arms, a generic summary.
    run = setup_cmd.run_script().splitlines()
    first = run.index("  case $form in")
    arms = run[first + 1:run.index("  esac", first)]
    assert arms == [*(f'    {setup_cmd._with_aliases(form)}) summary="{text}";;'
                      for form, text in setup_cmd.RUN_SUMMARIES.items()),
                    f"    {usage.replace('1:', '')}) ;;",
                    f'    ?*) ((${{#form}} > {setup_cmd.FORM_MAX})) || summary="{setup_cmd.NEW_FORM_SUMMARY}";;']
    assert set(setup_cmd.RUN_SUMMARIES) == set(FETCH_FORMS)
    # src names the forms only: an old name is the admin shell's, never printed (S7).
    assert {form for _, form in named} <= set(FETCH_FORMS), named


def test_not_fetched_is_every_word_of_dfr_setup_that_is_no_admin_shell_script() -> None:
    """F1 and F2 of the generic forms' review: each word dfr setup takes, a choice of its parser or
    a setup alias (surface.ALIASES: setup aws, the preparation's old name), is a form the tools
    fetch (FETCH_FORMS) or one of NOT_FETCHED, which they give the usage (MALFORMED_FORMS,
    MALFORMED_NAMES): a word the host adds later needs its decision here. tools, an alias until
    batch C, is a choice now (rule 36), and NOT_FETCHED, which the tools embed, kept its order: the
    tools did not change. No form dfr has is longer than FORM_MAX."""
    import argparse

    from dsql_fallback_replicator.cli import main, surface

    [commands] = [action for action in main.build_parser()._actions if isinstance(action, argparse._SubParsersAction)]
    [form] = [action for action in commands.choices["setup"]._actions if action.dest == "form"]
    aliases = {alias.old[1] for alias in surface.ALIASES if alias.old[0] == "setup"}
    assert aliases == {"aws"} and form.choices is not None and "tools" in form.choices
    assert setup_cmd.NOT_FETCHED == ("cloudformation", "sql", "ddl", "aws", "tools")
    words = set(form.choices) | aliases
    # A word with more than a-z in it is never fetched: the tools refuse it (_NOT_A_FORM), so
    # NOT_FETCHED, which they embed, need not name it. admin-policy (batch D, D26) is the IAM
    # policy for a person's IAM team, not an admin-shell script.
    letters = {word for word in words if word.isascii() and word.isalpha() and word.islower()}
    assert words - letters == {"admin-policy"}
    assert set(FETCH_FORMS) <= letters and set(setup_cmd.NOT_FETCHED) == letters - set(FETCH_FORMS)
    assert len(set(setup_cmd.NOT_FETCHED)) == len(setup_cmd.NOT_FETCHED) and not set(FETCH_ALIASES) & words
    assert max(len(word) for word in words) <= setup_cmd.FORM_MAX


# --------------------------------------------------------------------------- pasted run lines (H15)


_REDIRECTION = re.compile(r"^\s*(?:\d*[<>]|\||&&|;|\))")


def _wrapped_commands(text: str) -> list[list[str]]:
    """The commands a text prints, each as its lines: a line ending in `` \\`` goes on."""
    lines, found, current = text.splitlines(), [], []
    for line in lines:
        current.append(line)
        if not line.endswith(" \\"):
            if len(current) > 1:
                found.append(current)
            current = []
    return found


def wrap_problems(text: str) -> list[str]:
    """A wrapped command whose continuation, read as a command of its own (a backslash lost on the
    way, a terminal that broke the line), would change what runs: one that starts with a
    redirection, a pipe or an operator. zsh runs a lone ``2>&1 | tee clone.log)`` as NULLCMD
    (cat), which waits for input (H15). A value the person puts in first (``<form>``, one of
    ``runnable.OPERATOR_PLACEHOLDERS``) is no redirection: the line never runs as printed."""
    return [f"{lines[i]!r} goes on with {lines[i + 1]!r}" for lines in _wrapped_commands(text)
            for i in range(len(lines) - 1) if _REDIRECTION.match(lines[i + 1])
            and not lines[i + 1].lstrip().startswith(runnable.OPERATOR_PLACEHOLDERS)]


# With a long rehearsal name (LONG), admin_shell_setup's grep line was 97 columns; it is wrapped now
# (step 1c), so that case passes like the others.
@pytest.mark.parametrize("config", [None, REHEARSAL, LONG])
def test_the_bootstrap_block_pastes_into_zsh_and_bash(tmp_path: Path, config: Optional[str]) -> None:
    """The preparation script's own first run, before dfr-run exists: the block of dfr configure and
    dfr setup, pasted as the operator's terminal copies it (each line two columns in), gets the script
    once, writes the tools only (DFR_TOOLS_ONLY=yes) and hands the copy to ./dfr-run … --local, which
    shows it and asks (S24), keeping dfr-run's exit status, in zsh and in bash. The script itself
    never runs outside dfr-run. No line is longer than 76 columns, so an 80-column terminal never
    wraps one, and no wrap starts a line with a redirection."""
    lines = admin_shell_setup(INSTANCE, REGION, "prepare", config)
    block = "\n".join(lines)
    assert max(len(line) for line in lines) <= 76, block
    assert printed_problems(block) == [] and wrap_problems(block) == []
    script, log = runnable.script_names("prepare", config)
    name = log.removesuffix(".log")
    # The host's script as the block gets it: with DFR_TOOLS_ONLY=yes it writes a dfr-run (here one
    # that says how it was called) and stops; without it, it would run the whole preparation.
    host_script = ("main() {\n"
                   '  if [ "${DFR_TOOLS_ONLY:-}" = yes ]; then\n'
                   "    printf '#!/bin/sh\\necho \"dfr-run $*\"; exit 3\\n' > dfr-run && chmod +x dfr-run\n"
                   "    echo tools written; return 0\n"
                   "  fi\n"
                   "  echo ran; exit 4\n"
                   f"}}\n{SCRIPT_END}\n")
    for shell_name in SHELLS:
        shell = shell_or_skip(shell_name)
        home = tmp_path / shell_name
        home.mkdir()
        (tmp_path / "host-out").write_text(host_script)
        stub = _stub(tmp_path, [])
        pasted = "".join(f"  {line}\n" for line in lines) + "echo \"status $?\"\n"
        environment = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}"}
        stub_first(stub, environment)
        done = subprocess.run([shell, "-s"], input=pasted, capture_output=True, text=True, timeout=60,
                              env=environment)
        out = done.stdout.splitlines()
        assert out[-3:] == ["tools written", f"dfr-run {name} --local", "status 3"], (shell_name, done.stdout,
                                                                                      done.stderr)
        assert "ran" not in out and "incomplete" not in done.stdout
        assert (home / "dfr-setup" / script).exists() and not (home / "dfr-setup" / log).exists()
    fetched = [call for call in calls(tmp_path) if "StandardOutputContent" in call]
    assert len(fetched) <= len(SHELLS)                      # one fetch for each shell that ran


# The replicator's install directory, as the blocks test it (before a test points it elsewhere).
THE_HOST_S = runnable.HOST_MARK


def paste(shell: str, tmp_path: Path, home: Path, lines: Sequence[str], arms: Sequence[str] = (),
          before: Sequence[str] = (), path: Optional[str] = None,
          env: Optional[dict[str, str]] = None) -> subprocess.CompletedProcess[str]:
    """``lines`` pasted as the operator's terminal copies them (each line two columns in), then the
    exit status of the last; the stub aws answers Session Manager with ``host-out`` (``arms``
    first). ``before``: the shell's own settings, run first (``set -o noclobber``). ``path``: the
    PATH after the stub's (a shell without a tool). On a machine with the replicator's directory
    (``runnable.HOST_MARK``) a block says it is the host and fetches nothing: skipped there."""
    if any(f"[ -d {THE_HOST_S} ]" in line for line in lines) and Path(THE_HOST_S).exists():
        pytest.skip(f"{THE_HOST_S} is here: the blocks would say this is the replicator host")
    stub = _stub(tmp_path, arms)
    pasted = ("".join(f"{line}\n" for line in before) + "".join(f"  {line}\n" for line in lines)
              + "echo \"status $?\"\n")
    environment = {**os.environ, "HOME": str(home), "PATH": f"{path or os.environ['PATH']}", **(env or {})}
    environment["PATH"] = f"{stub}{os.pathsep}{environment['PATH']}"
    stub_first(stub, environment)
    return subprocess.run([shell, "-s"], input=pasted, capture_output=True, text=True, timeout=120, env=environment)


# The preparation's preview rows for clone_config.
PREVIEW_ROWS = ["  Kinesis stream   dfr-cdc", "  CDC role         dfr-dsql-cdc-c3611d53",
                "  CDC stream       from DSQL cluster exampleclusterid0123456789",
                "  host policy      dsql-fallback-replicator-c3611d53 on dfr-host",
                "  parameter group  dfr-c3611d53"]


@pytest.mark.parametrize("config", [None, LONG])
@pytest.mark.parametrize("shell_name", SHELLS)
def test_the_bootstrap_block_writes_the_tools_and_shows_the_real_script(tmp_path: Path, shell_name: str,
                                                                       config: Optional[str]) -> None:
    """The host's real preparation script, as it prints it for the bootstrap block (``dfr setup
    --packed``): the block writes the tools without an AWS call of its own (Session Manager's four
    calls only) and without a word on the screen (G03, G04: the tools' line is prepare.log's),
    then ./dfr-run prepare --local runs the copy it got without a second fetch: it checks the
    shell's account, and without a terminal it is the dry run (G04-prepare-dry-run): what it
    would create, nothing changed (exit 2), and the confirmed command for the copy shown. The
    copy, its values, the account and the full preview are in prepare.log, after the tools' line."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    home.mkdir()
    path = config or SERVICE_CONFIG
    (tmp_path / "host-out").write_text(setup_cmd.render_cli(clone_config(), path, role="dfr-host",
                                                            instance_id=INSTANCE, tools_line=False))
    lines = admin_shell_setup(INSTANCE, REGION, "prepare", config)
    done = paste(shell, tmp_path, home, lines)
    out = [line for line in done.stdout.splitlines() if line]   # the block shows the host's empty stderr
    assert out[-1] == "status 2", done.stdout + done.stderr
    # That empty line is the one blank line before the output, not two (R-B): the paste, then
    # the dry run's line 1.
    assert done.stdout.splitlines()[:2] == ["", "dry run: nothing changed (no terminal to ask in)"], done.stdout
    directory = home / "dfr-setup"
    stem = _stem(config)
    assert (directory / f"dfr-fetch{stem}").read_text() == setup_cmd.fetch_script(INSTANCE, REGION, path)
    assert (directory / "dfr-run").read_text() == setup_cmd.run_script()
    assert _called(tmp_path) == [*_session("prepare"), "sts get-caller-identity"]
    assert "written in ~/dfr-setup" not in done.stdout
    # What it would create, by kind, then the confirmed command, which runs the copy shown
    # (--local), not a new fetch.
    assert out[:7] == ["dry run: nothing changed (no terminal to ask in)", *PREVIEW_ROWS,
                       "next: [admin shell] create them in ap-northeast-2, account 111122223333:"], out
    assert _joined(out[7:-1]) == [run_command("prepare", config, yes=True, local=True).text]
    assert done.stderr.count("note:") == 0
    log = (directory / f"prepare{stem}.log").read_text().splitlines()
    assert re.fullmatch(rf"dfr-fetch{stem} and dfr-run written in ~/dfr-setup \(\d\d:\d\d UTC\)", log[0])
    assert re.fullmatch(LOG_STAMP, log[1]) and log[1].startswith(f"# ./dfr-run prepare{stem}, "), log
    assert re.fullmatch(rf"dfr-run: dfr-prepare{stem}\.sh, the copy fetched at \d\d:\d\d UTC", log[2]), log
    assert log[3].startswith("# dsql-fallback-replicator ") and "the AWS preparation for" in log[3]
    values = log.index("the values it runs with (NAME=value in front of ./dfr-run changes one):")
    assert [v.strip().split("=", 1)[0] for v in log[values + 1:values + 5]] == ["REGION", "DSQL_CLUSTER",
                                                                            "REPLICATOR_ROLE", "SOURCE_CLUSTER"]
    assert log[values + 5] == "this shell's AWS account: 111122223333 (checked)"
    assert log[values + 7:values + 13] == ["would create in ap-northeast-2, account 111122223333 (billed from now on):",
                                           *PREVIEW_ROWS]
    assert printed_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("earlier_tools", [False, True])
@pytest.mark.parametrize("cut", ["empty", "cut"])
def test_an_incomplete_preparation_script_in_the_bootstrap_says_one_line_and_runs_nothing(
        tmp_path: Path, shell_name: str, earlier_tools: bool, cut: str) -> None:
    """A dfr setup that failed on the host (nothing on stdout) or a script without its last line
    that unpacked whole (``# dfr-end`` is checked on what was unpacked): the block's last if prints
    its one line and leaves status 1, and nothing of the script runs: no tool is written, no AWS
    call is made but Session Manager's, no log is kept. Nothing else is said either: before the
    2026-12-07 hands-on test bash ran the cut script (a syntax error) and an earlier dfr-run said
    it was incomplete once more. What unpacked stays, to be read; nothing came, nothing is saved."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path) if earlier_tools else tmp_path / "home"
    home.mkdir(exist_ok=True)
    whole = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                 tools_line=False)
    (tmp_path / "host-out").write_text("" if cut == "empty" else whole[:len(whole) // 2])
    done = paste(shell, tmp_path, home, admin_shell_setup(INSTANCE, REGION, "prepare"))
    out = [line for line in done.stdout.splitlines() if line]
    assert out == [NOTHING_CAME, "status 1"], done.stdout + done.stderr
    assert done.stderr == ""
    directory = home / "dfr-setup"
    expected = [*(["dfr-prepare.sh"] if cut == "cut" else []), *(["dfr-fetch", "dfr-run"] if earlier_tools else [])]
    # dfr-fetch.err: send-command's answer, as dfr-fetch keeps it (the 2026-12-19 retest, problem 18).
    assert sorted(p.name for p in directory.iterdir() if p.name not in ("dfr-fetch.json", "dfr-fetch.err")) == \
        sorted(expected)
    assert _called(tmp_path) == _session("prepare") and not (directory / "prepare.log").exists()
    if earlier_tools:
        assert (directory / "dfr-run").read_text() == setup_cmd.run_script()


# --------------------------------------------------------------------------- the block stops at its first failure


# The 2026-12-07 hands-on test pasted the bootstrap block with an expired token: five errors for
# that one cause. Its stub arms: send-command refused; the waiter when the host's command failed
# (status Failed) and when it gave up; GetCommandInvocation refused (the waiter calls it too).
EXPIRED = ("An error occurred (ExpiredTokenException) when calling the SendCommand operation: The security "
           "token included in the request is expired")
REFUSED = f'"ssm send-command"*) echo "{EXPIRED}" >&2; exit 254;;'
WAIT_FAILED = ("\"ssm wait command-executed\"*) echo 'Waiter CommandExecuted failed: Waiter encountered a terminal "
               "failure state: For expression \"Status\" we matched expected path: \"Failed\"' >&2; exit 255;;")
WAIT_TIMEOUT = ("\"ssm wait command-executed\"*) echo 'Waiter CommandExecuted failed: Max attempts exceeded' >&2; "
                "exit 255;;")
DENIED = ("An error occurred (AccessDeniedException) when calling the GetCommandInvocation operation: User: "
          "arn:aws:sts::111122223333:assumed-role/admin/me is not authorized to perform: ssm:GetCommandInvocation")
NOCLOBBER = {"bash": "set -o noclobber", "zsh": "setopt noclobber"}
# What dfr setup prints on stderr for a configuration it refuses: the host's error.
HOST_ERROR = ["config invalid: /etc/dsql-fallback-replicator/config.yaml", "  target.host: missing"]
# The bootstrap block of each form, and the tools-only block (S35).
BLOCK_FORMS = [*FETCH_FORMS, "tools"]
SESSION_MANAGER = ["ssm send-command", "ssm wait command-executed", "ssm get-command-invocation",
                   "ssm get-command-invocation"]
# The blocks of the forms that call aws dsql ask the AWS CLI first (runnable.CLI_PROBE, other34):
# --generate-cli-skeleton prints a request's skeleton, with no request, credentials or region.
PROBED = "dsql create-stream"


def _session(form: str, made: Sequence[str] = SESSION_MANAGER) -> list[str]:
    """The calls a form's block makes: the CLI probe first for ``runnable.PROBE_FORMS``, then
    ``made`` (Session Manager's)."""
    return [*([PROBED] if form in runnable.PROBE_FORMS else []), *made]


def _block(form: str, config: Optional[str] = None) -> list[str]:
    if form == "tools":
        return admin_shell_tools(INSTANCE, REGION, config)
    return admin_shell_setup(INSTANCE, REGION, form, config)


def _script(form: str, config: Optional[str] = None) -> str:
    """The script a block saves: the preparation, for every block since batch C (the clone's, the
    stream's and the teardown's write the tools from it, then run ``./dfr-run FORM``: rule 36)."""
    return runnable.script_names("prepare", config)[0]


def _admin_shell(tmp_path: Path, home: Path, form: str) -> Path:
    """~/dfr-setup as an earlier paste left it: a whole copy of the script the block saves
    (``_script``), which says when it runs, and a dfr-run that says how it was called (exit 5)."""
    directory = home / "dfr-setup"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / _script(form)).write_text(
        f"main() {{\n  echo 'the copy saved before ran'; touch {tmp_path}/earlier-ran\n}}\n{SCRIPT_END}\n")
    (directory / "dfr-run").write_text(
        f'#!/bin/sh\necho "dfr-run $*"; echo "$*" >> {tmp_path}/dfr-run-calls; exit 5\n')
    (directory / "dfr-run").chmod(0o755)
    return directory


def _host_script(tmp_path: Path) -> str:
    """The host's script as the block gets it: with DFR_TOOLS_ONLY=yes it writes a dfr-run of its
    own (exit 3) and stops; without it, it would run."""
    return ("main() {\n"
            '  if [ "${DFR_TOOLS_ONLY:-}" = yes ]; then\n'
            f"    printf '#!/bin/sh\\necho \"new dfr-run $*\"; echo \"$*\" >> {tmp_path}/dfr-run-calls; exit 3\\n' "
            "> dfr-run && chmod +x dfr-run\n"
            "    echo 'new tools written'; return 0\n"
            "  fi\n"
            "  echo 'the new script ran'; exit 4\n"
            f"}}\n{SCRIPT_END}\n")


def _nothing_ran(tmp_path: Path) -> bool:
    return not (tmp_path / "earlier-ran").exists() and not (tmp_path / "dfr-run-calls").exists()


def _called(tmp_path: Path) -> list[str]:
    return [call.split(" --")[0] for call in calls(tmp_path)]


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
@pytest.mark.parametrize("earlier", [False, True])
def test_a_refused_send_command_is_the_one_error_and_nothing_runs(tmp_path: Path, shell_name: str, form: str,
                                                                  earlier: bool) -> None:
    """The 2026-12-07 hands-on test: an expired token printed send-command's error, three "--command-id:
    expected one argument", "dfr-setup.sh is incomplete" and "no such file or directory: ./dfr-run".
    Then it was that error and NOTHING_CAME; since the 2026-12-19 retest (problem 18) it is one line
    in plain words with what to do, ``runnable.EXPIRED``, in place of NOTHING_CAME (AWS's answer in
    dfr-fetch.err), status 1, for every form and the tools-only block: one AWS call, the copy saved
    before is removed and not run, and dfr-run is not called. Another refusal is AWS's answer,
    folded to 76 columns, then NOTHING_CAME."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form) if earlier else home / "dfr-setup"
    done = paste(shell, tmp_path, home, _block(form), [REFUSED])
    assert done.stderr == "", done.stderr
    assert done.stdout.splitlines() == [runnable.EXPIRED, "status 1"]
    assert (home / "dfr-setup" / "dfr-fetch.err").read_text() == EXPIRED + "\n"
    assert _called(tmp_path) == _session(form, ["ssm send-command"])
    assert not (directory / _script(form)).exists() and _nothing_ran(tmp_path)
    if earlier and form == "clone":
        denied = DENIED.replace("GetCommandInvocation", "SendCommand")
        done = paste(shell, tmp_path, home, _block(form), [f'"ssm send-command"*) echo "{denied}" >&2; exit 254;;'])
        said = done.stdout.splitlines()
        assert said[-2:] == [NOTHING_CAME, "status 1"] and " ".join(" ".join(said[:-2]).split()) == denied
        assert max(len(line) for line in said) <= 76 and len(said) > 3, said


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
def test_the_host_s_error_is_shown_when_its_command_failed_and_nothing_runs(tmp_path: Path, shell_name: str,
                                                                            form: str) -> None:
    """dfr setup refused the configuration on the host: the waiter fails too, and its two lines are
    dropped, as dfr-fetch drops them; the host's own stderr is shown, then NOTHING_CAME (the AWS
    CLI's text output adds a blank line), status 1. Nothing runs, and nothing is saved: the empty
    answer does not unpack."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form)
    (tmp_path / "host-err").write_text("\n".join(HOST_ERROR) + "\n")
    done = paste(shell, tmp_path, home, _block(form), [WAIT_FAILED])
    assert done.stderr == ""
    assert [line for line in done.stdout.splitlines() if line] == [*HOST_ERROR, NOTHING_CAME, "status 1"]
    assert _called(tmp_path) == _session(form)
    assert not (directory / _script(form)).exists() and _nothing_ran(tmp_path)


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("so_far", ["nothing", "half"])
def test_a_host_that_did_not_answer_in_time_runs_nothing(tmp_path: Path, shell_name: str, so_far: str) -> None:
    """The waiter gave up (about 100 seconds: the host's SSM agent does not answer, or dfr setup is
    still at work): its line is dropped, what the host printed so far is saved, and NOTHING_CAME is
    the one line, status 1. Nothing of the half script runs (it would write the tools first)."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "prepare")
    whole = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                 tools_line=False)
    (tmp_path / "host-out").write_text(whole[:len(whole) // 2] if so_far == "half" else "")
    done = paste(shell, tmp_path, home, _block("prepare"), [WAIT_TIMEOUT])
    assert done.stderr == ""
    assert [line for line in done.stdout.splitlines() if line] == [NOTHING_CAME, "status 1"]
    assert _called(tmp_path) == _session("prepare") and _nothing_ran(tmp_path)
    assert not (directory / "dfr-fetch").exists() and not (directory / "prepare.log").exists()


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_refused_get_command_invocation_is_said_once(tmp_path: Path, shell_name: str) -> None:
    """No ssm:GetCommandInvocation: the waiter (which calls it) fails silently, the first get says
    AccessDenied, and the second is not made (``&&``); then NOTHING_CAME, status 1. Before: the
    error twice, then incomplete, then no such file."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "prepare")
    arms = [f'"ssm wait command-executed"*) echo "Waiter CommandExecuted failed: {DENIED}" >&2; exit 255;;',
            f'"ssm get-command-invocation"*) echo "{DENIED}" >&2; exit 254;;']
    done = paste(shell, tmp_path, home, _block("prepare"), arms)
    assert done.stderr.splitlines() == [DENIED]
    assert done.stdout.splitlines() == [NOTHING_CAME, "status 1"]
    assert _called(tmp_path) == _session("prepare", SESSION_MANAGER[:3]) and _nothing_ran(tmp_path)
    assert not (directory / "dfr-prepare.sh").exists()


# An AWS CLI older than aws dsql: argparse's refusal of the operation, exit 252 (as AWS CLI v2's).
NO_DSQL = ('"dsql create-stream"*) echo "aws: error: argument operation: Invalid choice, valid choices '
           'are: create-cluster" >&2; exit 252;;')


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
def test_an_aws_cli_without_dsql_create_stream_is_said_before_the_fetch(tmp_path: Path, shell_name: str,
                                                                        form: str) -> None:
    """other34 of the 2026-12-09 CLI benchmark: an AWS CLI without aws dsql create-stream got the
    whole preparation (or the stream's script), then failed at its step with an argparse error. Now
    the blocks of the forms that call it (PROBE_FORMS) ask the CLI first, with no request: its two
    lines, then NOTHING_CAME, status 1, no Session Manager call, the copy saved before removed and
    not run. The clone's block and the tools-only block call no aws dsql: they fetch as before."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form)
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    done = paste(shell, tmp_path, home, _block(form), [NO_DSQL])
    assert done.stderr == "", done.stderr           # the CLI's own error is not shown: the two lines say it
    if form in runnable.PROBE_FORMS:
        # One line 1 in place of NOTHING_CAME (canonical 2: W).
        assert done.stdout.splitlines() == [runnable.OLD_CLI, "status 1"]
        assert calls(tmp_path) == [f"{PROBED} --generate-cli-skeleton"]
        assert _nothing_ran(tmp_path) and not (directory / _script(form)).exists()
    else:
        assert _called(tmp_path) == SESSION_MANAGER and "aws dsql" not in done.stdout
        assert (directory / _script(form)).read_text() == _host_script(tmp_path)


def test_the_cli_probe_asks_no_request_and_reads_as_one_command() -> None:
    """--generate-cli-skeleton prints the request's skeleton and returns: no credentials, no region,
    no call (so it never needs the block's R). Its two lines join into the one command, and the arm
    says what to do in the operator's words."""
    assert " ".join(part.strip().removesuffix(" \\") for part in runnable.CLI_PROBE) == (
        "elif ! aws dsql create-stream --generate-cli-skeleton > /dev/null 2>&1; then")
    assert "--region" not in " ".join(runnable.CLI_PROBE) and "$R" not in " ".join(runnable.CLI_PROBE)
    assert runnable.OLD_CLI == "refused: this AWS CLI has no aws dsql create-stream; update it"
    assert set(runnable.PROBE_FORMS) < set(FETCH_FORMS) and "clone" not in runnable.PROBE_FORMS


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("host", ["whole", "empty"])
@pytest.mark.parametrize("earlier", [None, "", EXPIRED])
def test_with_noclobber_the_block_never_runs_a_copy_saved_before(tmp_path: Path, shell_name: str, host: str,
                                                                 earlier: Optional[str]) -> None:
    """Found by the judges of the 2026-12-07 hands-on test: in a shell with noclobber, ``>`` refused
    to overwrite the copy saved before ("file exists"), which then passed the check, ran, and went
    to dfr-run. The block removes it first: the host's new script is saved and is the one that
    runs; when the host sends none, nothing runs. ``earlier``: the dfr-fetch.err an earlier fetch
    left (empty after a good one; AWS's answer after expired credentials): the block writes over
    it (``2>|``), so send-command runs and the old answer is never said (the second review of the
    2026-12-19 fixes: ``cannot overwrite existing file``, then the old refusal, at every paste)."""
    shell = shell_or_skip(shell_name)
    (tmp_path / "kept").write_text("kept\n")
    refused = subprocess.run([shell, "-c", f"{NOCLOBBER[shell_name]}; echo again > kept"], cwd=tmp_path,
                             capture_output=True, text=True, timeout=30)
    assert refused.returncode != 0 and (tmp_path / "kept").read_text() == "kept\n"     # the option is on
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "prepare")
    if earlier is not None:
        (directory / "dfr-fetch.err").write_text(earlier + "\n" if earlier else "")
    if host == "whole":
        (tmp_path / "host-out").write_text(_host_script(tmp_path))
    done = paste(shell, tmp_path, home, _block("prepare"), before=[NOCLOBBER[shell_name]])
    assert done.stderr == "" and not (tmp_path / "earlier-ran").exists()
    out = [line for line in done.stdout.splitlines() if line]
    assert _called(tmp_path) == _session("prepare")
    if host == "whole":
        assert out == ["new tools written", "new dfr-run prepare --local", "status 3"]
        assert (directory / "dfr-prepare.sh").read_text() == _host_script(tmp_path)
    else:
        assert out == [NOTHING_CAME, "status 1"] and _nothing_ran(tmp_path)


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
def test_every_form_s_block_runs_a_whole_script_as_before(tmp_path: Path, shell_name: str, form: str) -> None:
    """A whole script: the preparation's block writes the tools from it and hands it to the new
    dfr-run (``--local``); another form's block (batch C, rule 36) writes the tools from it too, then
    calls the new dfr-run with the form alone (``./dfr-run clone``: it gets the form's script
    itself); the tools-only block (S35) writes the tools and calls no dfr-run. Once each, the
    block's status the run's, and the copy saved before never runs."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form)
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    done = paste(shell, tmp_path, home, _block(form))
    assert done.stderr == "" and not (tmp_path / "earlier-ran").exists()
    out = [line for line in done.stdout.splitlines() if line]
    expected = {"prepare": ["new tools written", "new dfr-run prepare --local", "status 3"],
                "tools": ["new tools written", "status 0"]}
    assert out == expected.get(form, ["new tools written", f"new dfr-run {form}", "status 3"]), out
    assert (tmp_path / "dfr-run-calls").exists() == (form != "tools")
    if form != "tools":
        run = "prepare --local" if form == "prepare" else form
        assert (tmp_path / "dfr-run-calls").read_text() == f"{run}\n"
    assert _called(tmp_path) == _session(form)
    # Each Session Manager call has the block's region (rendered_problems reads only the fetch if's
    # first line), and the three after send-command its command id; the probe has neither.
    made = [call for call in calls(tmp_path) if not call.startswith(PROBED)]
    assert all(f" --region {REGION} " in call for call in made), made
    assert all(" --command-id command-1 " in call for call in made[1:]), made
    if form in runnable.PROBE_FORMS:
        assert calls(tmp_path)[0] == f"{PROBED} --generate-cli-skeleton"
    # Unpacked, the host's script byte for byte (the text output's extra newline is gone too).
    assert (directory / _script(form)).read_text() == _host_script(tmp_path)


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, STAGING, LONGER])
def test_the_block_up_to_its_first_fi_gets_the_script_without_running_it(tmp_path: Path, shell_name: str,
                                                                         config: Optional[str]) -> None:
    """F6, read the script first (getting started, runbook): the block up to its first ``fi`` gets
    and saves the script and runs none of it; the operator reads it; the rest of the block, from
    ``if grep``, then runs it as the whole block does, without a second fetch. STAGING's and
    LONGER's run line is three lines (broken after ``bash`` and after its ``&&``)."""
    shell = shell_or_skip(shell_name)
    lines = admin_shell_setup(INSTANCE, REGION, "prepare", config)
    end = lines.index("fi") + 1
    assert lines[end].startswith("if grep -qs 'dfr-end$' ")
    home = tmp_path / "home"
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    script = runnable.script_names("prepare", config)[0]
    name = runnable.script_names("prepare", config)[1].removesuffix(".log")
    reading = ['echo "fetched $?"', "ls ~/dfr-setup > ~/after-the-fetch", f"cat ~/dfr-setup/{script} > ~/read"]
    done = paste(shell, tmp_path, home, [*lines[:end], *reading, *lines[end:]])
    assert done.stderr == ""
    out = [line for line in done.stdout.splitlines() if line]
    assert out == ["fetched 0", "new tools written", f"new dfr-run {name} --local", "status 3"], out
    # Nothing ran before; dfr-fetch.err is send-command's answer (the 2026-12-19 retest, problem 18).
    assert (home / "after-the-fetch").read_text().split() == sorted([script, "dfr-fetch.err"])
    assert (home / "read").read_text() == _host_script(tmp_path)
    assert _called(tmp_path) == _session("prepare")


# The longest rehearsal stem whose blocks stay within BLOCK_WIDTH (test_runnable sweeps 1 to 48).
WIDEST = f"/etc/dsql-fallback-replicator/{'r' * 48}.yaml"


@pytest.mark.parametrize("config", [None, REHEARSAL, STAGING, LONG, LONGER, WIDEST])
def test_every_block_has_the_shape_that_stops_at_its_first_failure(config: Optional[str]) -> None:
    """Every form's block and the tools-only block, for the service's and a rehearsal's names: the
    first command removes the form's script; the fetch is one ``if`` whose first arm is the
    replicator host's (HOST_MARK there: it says so and asks AWS nothing), its ``elif`` on
    send-command, ended by the block's only lone ``fi``; the last ``if`` runs only a script grep -qs
    finds whole, else the
    NOTHING_CAME line. Paste-safe (H15): within BLOCK_WIDTH but for a one-word line, continuation
    lines at +2, and no line starts with an operator or a redirection. STAGING's run line, broken
    after its &&, was 73 before the review of the first-failure change."""
    for form in BLOCK_FORMS:
        lines = _block(form, config)
        text = "\n".join(lines)
        script = _script(form, config)
        assert printed_problems(text) == [] and wrap_problems(text) == [], text
        assert all(len(line) <= BLOCK_WIDTH for line in lines if len(line.strip().removesuffix(" \\").split()) > 1)
        assert not any(_REDIRECTION.match(line) for line in lines), text
        start = 0
        for number, line in enumerate(lines):
            if number and lines[number - 1].endswith(" \\"):
                assert len(line) - len(line.lstrip()) == start + 2, (form, line)
            else:
                start = len(line) - len(line.lstrip())
        assert _block_commands(lines)[0] == f"mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f {script}"
        guard = lines.index(f"if [ -d {runnable.HOST_MARK} ]; then")
        assert lines[guard + 1] == f'  W="{runnable.ON_THE_HOST}"'
        fetch = next(number for number, line in enumerate(lines) if line.startswith("elif C=$(aws ssm send-command "))
        end = lines.index("fi")
        # The forms that call aws dsql: the CLI probe's arm between the host's and the fetch (other34).
        probe = [*runnable.CLI_PROBE, f'  W="{runnable.OLD_CLI}"']
        asks = probe if form in runnable.PROBE_FORMS else []
        assert lines[guard + 2:fetch] == asks, (form, lines[guard + 2:fetch])
        assert lines.count("fi") == 1 and guard + 2 + len(asks) == fetch < end
        # A refused send-command (the 2026-12-19 retest, problem 18): expired credentials are W,
        # any other answer is printed folded; nothing runs after either.
        assert lines[end - 3:end] == ["elif grep -qE 'xpiredToken|has expired' dfr-fetch.err; then",
                                      f'  W="{runnable.EXPIRED}"', "else fold -s -w 76 dfr-fetch.err"]
        assert not any(line.startswith(("if C=", "else")) for line in lines[:end - 1])
        assert not any("bash " in line or "./dfr-run" in line for line in lines[:end])
        assert _block_commands(lines[end + 1:])[0] == f"if grep -qs 'dfr-end$' {script}; then"
        assert lines[-1] == f'else echo "${{W:-{NOTHING_CAME}}}"; false; fi'


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
def test_a_block_pasted_on_the_replicator_host_says_so_and_asks_aws_nothing(
        tmp_path: Path, shell_name: str, form: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The benchmark review of 2026-12-09, rank 12 (2), quick win 14: a block printed on the host
    and pasted there, in its own Session Manager terminal, failed with AccessDenied for the host's
    own role on ssm:SendCommand, which read as a permission to grant it. Now its first arm finds
    the replicator's directory (HOST_MARK; here a directory of the test's): the two lines that say
    where it belongs, no AWS call, the copy saved before removed, nothing run, then NOTHING_CAME,
    status 1. Elsewhere the same block fetches as before. ShellCheck finds no warning in it."""
    shell = shell_or_skip(shell_name)
    mark = tmp_path / "opt" / "dsql-fallback-replicator"
    mark.mkdir(parents=True)
    monkeypatch.setattr(runnable, "HOST_MARK", str(mark))
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form)
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    lines = _block(form)
    assert f"if [ -d {mark} ]; then" in lines
    done = paste(shell, tmp_path, home, lines)
    assert done.stderr == "", done.stderr
    assert done.stdout.splitlines() == [runnable.ON_THE_HOST, "status 1"]
    assert calls(tmp_path) == [] and _nothing_ran(tmp_path) and not (directory / _script(form)).exists()
    assert runnable.ON_THE_HOST == "refused: this is the replicator host; paste it in the admin shell"
    mark.rmdir()
    again = paste(shell, tmp_path, home, lines)
    assert _called(tmp_path) == _session(form) and "replicator host" not in again.stdout
    assert (directory / _script(form)).read_text() == _host_script(tmp_path)
    shellcheck = shutil.which("shellcheck")
    if shellcheck:
        (tmp_path / "block.sh").write_text("#!/usr/bin/env bash\n" + "\n".join(_block(form)) + "\n")
        checked = subprocess.run([shellcheck, "-S", "warning", str(tmp_path / "block.sh")], capture_output=True,
                                 text=True, timeout=60)
        assert checked.returncode == 0, checked.stdout


def test_the_host_s_mark_is_the_install_directory_and_the_blocks_test_it_first() -> None:
    """D4 of the batch's plan: the install directory (deploy/install.sh's VENV), not
    /usr/local/bin/dfr, which a PC may hold for another program; tested before any AWS call and
    after the gunzip check, in every form's block and the tools-only block (the docs quote the
    preparation's: test_docs)."""
    install = (Path(__file__).parents[2] / "deploy" / "install.sh").read_text()
    assert f"VENV=$ROOT{runnable.HOST_MARK}\n" in install
    assert runnable.BINARY.startswith(runnable.HOST_MARK + "/")
    for config in (None, LONGER):
        for form in BLOCK_FORMS:
            lines = _block(form, config)
            guard = lines.index(f"if [ -d {runnable.HOST_MARK} ]; then")
            first = runnable.CLI_PROBE[0] if form in runnable.PROBE_FORMS else "elif C=$(aws "
            assert lines[guard - 1] == runnable.GUNZIP_CHECK and lines[guard + 2].startswith(first)
            assert not any("aws " in line for line in lines[:guard])


def _block_commands(lines: Sequence[str]) -> list[str]:
    """A block's lines, each wrapped command joined back into one (its indent kept)."""
    commands: list[str] = []
    for line in lines:
        if commands and commands[-1].endswith(" \\"):
            commands[-1] = commands[-1].removesuffix(" \\") + " " + line.strip()
        else:
            commands.append(line)
    return commands


@pytest.mark.parametrize("config", [SERVICE_CONFIG, LONG])
def test_no_printed_command_of_the_scripts_wraps_into_another_meaning(tmp_path: Path, config: str) -> None:
    """The preparation and clone scripts' output, and dfr-fetch's: each wrapped command joins back into
    the command it is, and no continuation reads as a command of its own."""
    texts = []
    ran = run_script(setup_cmd.render_cli(clone_config(), config, role="dfr-host", instance_id=INSTANCE),
                     tmp_path / "prepare", list(PREPARE), name="dfr-prepare.sh")
    assert ran.code == 0, ran.err
    texts.append(ran.out + ran.err)
    unreachable = ['*"--query StandardOutputContent"*) echo unreachable;;',
                   "*describe-network-interfaces*) printf 'interface\\ti-0ffff\\n';;"]
    ran = run_script(setup_cmd.render_clone(clone_config(), config, role="dfr-host", instance_id=INSTANCE,
                                            host_groups=["sg-0aaa1111bbbb2222c"]),
                     tmp_path / "clone", unreachable, name="dfr-clone.sh")
    texts.append(ran.out + ran.err)
    for text in texts:
        assert printed_problems(text) == [] and wrap_problems(text) == [], text
        for lines in _wrapped_commands(text):
            joined = " ".join(line.strip().removesuffix(" \\").strip() for line in lines)
            assert "  " not in joined and not joined.endswith("\\"), lines


def test_the_wrap_check_finds_the_hands_on_s_line() -> None:
    """The 117-column line of the hands-on, as an 80-column terminal broke it."""
    broken = ("    grep -q 'dfr-end$' dfr-clone.sh && (set -o pipefail; AWS_DEFAULT_OUTPUT=json bash \\\n"
              "      dfr-clone.sh \\\n      2>&1 | tee clone.log)")
    assert wrap_problems(broken) == ["'      dfr-clone.sh \\\\' goes on with '      2>&1 | tee clone.log)'"]


# --------------------------------------------------------------------------- the packed transport (rank 15)


TOOLS4 = Path(__file__).parent / "tools4"
# Tools 5 frozen from 1be2857 (fetch_script(INSTANCE, REGION), run_script() and the typical stream,
# render_stream(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)), before batch
# E gave their variables whole words (STYLE rule 45): written from that tree, never by hand.
TOOLS5 = Path(__file__).parent / "tools5"


def _wire_prepare(tmp_path: Path) -> tuple[str, str]:
    """The service's preparation with values at AWS's longest (test_setup_scripts.WIRE_VALUES), as
    this host prints it: plain, past SSM_SAFE; and what the host says on stderr to a plain request
    for it through Session Manager (its refusal, commands._too_long_unpacked)."""
    from .setup_harness import OVER_SSH, host_setup
    from .test_setup_scripts import WIRE_VALUES, _wire

    cfg, role = _wire("aurora-mysql", "aurora", "secret"), WIRE_VALUES["role"]
    plain = host_setup(tmp_path / "host", cfg, ["setup"], role=role, ancestors=OVER_SSH, instance=INSTANCE)
    refusal = host_setup(tmp_path / "host", cfg, ["setup"], role=role)
    assert plain.code == 0 and len(plain.out.encode()) > setup_cmd.SSM_SAFE and plain.out.endswith(SCRIPT_END + "\n")
    assert refusal.code == 2 and refusal.out == "" and "too long to come unpacked" in refusal.err
    return plain.out, refusal.err


def _refusing(tmp_path: Path, script: str, refusal: str) -> None:
    """The host of this version, for the stub: a plain request gets the refusal on stderr and
    nothing on stdout; a --packed one gets the script packed."""
    (tmp_path / "host-out").write_text(script)
    (tmp_path / "host-out.plain").write_text("")
    (tmp_path / "host-err.plain").write_text(refusal)


def test_dfr_fetch_gets_a_script_past_the_old_cut_whole_through_bash_3_2(tmp_path: Path) -> None:
    """The round trip: the real dfr-fetch, under macOS's /bin/bash (3.2) when there is one, asks
    --packed, unpacks and saves the host's script byte for byte, past the 24,000 characters a plain
    answer would have been cut at (the configuration's path at 80, values that do not compress)."""
    from .test_setup_scripts import WIRE_VALUES, _wire

    bash = "/bin/bash" if Path("/bin/bash").exists() else shell_or_skip("bash")
    cfg = _wire("aurora-mysql", "aurora", "secret")
    script = setup_cmd.render_cli(cfg, WIRE_VALUES["path"], role=WIRE_VALUES["role"], instance_id=INSTANCE)
    assert len(script.encode()) > setup_cmd.SSM_LIMIT
    home = install(tmp_path, WIRE_VALUES["path"])
    (tmp_path / "host-out").write_text(script)
    name = f"dfr-fetch{_stem(WIRE_VALUES['path'])}"
    done = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && {bash} ./{name} prepare")
    assert done.returncode == 0 and done.stderr == "", done.stderr
    saved = home / "dfr-setup" / runnable.script_names("prepare", WIRE_VALUES["path"])[0]
    assert saved.read_text() == script
    assert asked(tmp_path) == [json.dumps({"commands": [f"sudo -u dfr {BINARY} {WIRE_VALUES['path']} setup --packed"]},
                                          separators=(",", ":"))]
    assert len(setup_cmd.packed(script)) < len(script.encode()) * 0.6
    assert "saved as" in done.stdout and "(complete)" in done.stdout


# The decoders as the admin shell runs them (P8): the block's S= lines and dfr-fetch's, taken from
# the generated text, on the payload cut at each length, through this machine's base64 and gunzip.
def _block_decoder(form: str = "clone") -> str:
    lines = _block(form)
    start = next(number for number, line in enumerate(lines) if line.lstrip().startswith("S=$("))
    end = lines.index("elif grep -qE 'xpiredToken|has expired' dfr-fetch.err; then")    # the refused arm next
    assert lines[start - 1].endswith("--output text --no-cli-pager")
    return "\n".join(lines[start:end])


def _fetch_decoder() -> str:
    [line] = [line for line in setup_cmd.fetch_script(INSTANCE, REGION).splitlines() if line.startswith("elif ! OUT=")]
    assert line.endswith("then OUT=; fi") and "gunzip -c" in line
    assert "[[ $OUT == *'# dfr-end' ]] ||" in setup_cmd.fetch_script(INSTANCE, REGION)
    return line.removeprefix("el")


def _outcomes(shell: str, tmp_path: Path, payload: str, cuts: Sequence[int], script: str, decoder: str,
              saved: str) -> dict[int, str]:
    """Each cut of ``payload`` through ``decoder`` in one run of ``shell``: "saved" (the script, byte
    for byte), "DIFFERENT" (something else saved: never), or nothing. ``O``, ``OUT``: the cut as
    the command substitution of the AWS CLI's answer holds it (trailing newlines gone); ``saved``:
    the test that it saved something, which then is in ``got``. One fork per decoder's step."""
    work = tmp_path / f"cuts-{Path(shell).name}"
    work.mkdir(parents=True)
    (work / "wire").write_text(payload)
    (work / "expected").write_text(script)
    (work / "cuts").write_text("".join(f"{n}\n" for n in cuts))
    loop = ("W=$(cat wire; echo x); W=${W%x}; NL=$'\\n'\n"
            "while read -r n; do\n"
            "  O=${W:0:$n}; while [[ $O == *$NL ]]; do O=${O%$NL}; done; OUT=$O\n"
            f"{decoder}\n"
            f"  if {saved}; then\n"
            '    if cmp -s got expected; then echo "$n saved"; else echo "$n DIFFERENT"; fi; rm -f got dfr-prepare.sh\n'
            "  fi\n"
            "done < cuts\n")
    done = subprocess.run([shell, "-c", loop], cwd=work, capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, done.stderr
    return {int(n): outcome for n, outcome in (line.split() for line in done.stdout.splitlines())}


def _kept(payload: str, n: int) -> bool:
    """Whether a cut at ``n`` keeps every character that carries data: only the final newline and
    base64's padding may go."""
    return payload[:n].rstrip("\n").rstrip("=") == payload.rstrip("\n").rstrip("=")


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_cut_payload_never_saves_a_script_in_the_block_or_dfr_fetch(tmp_path: Path, shell_name: str) -> None:
    """Session Manager's cut at any point (P8), through the real decoders: every cut length of a
    small packed script (about 1,000 characters) and, for the packed preparation, every multiple of
    77, each of the last 12 characters before its newline, 0, a quarter and a half. Nothing is
    saved but the script itself, byte for byte, and only when nothing that carries data was cut
    (the shells may find different base64s: zsh's startup files may put GNU's first).
    The block in bash and zsh; dfr-fetch's line in bash, under its pipefail."""
    import random
    import string

    from .test_setup_scripts import WIRE_VALUES, _wire

    shell = shell_or_skip(shell_name)
    rng = random.Random(15)
    small = (f"main() {{\n  echo {''.join(rng.choice(string.ascii_letters) for _ in range(850))}\n}}\n"
             f"{SCRIPT_END}\n")
    large = setup_cmd.render_cli(_wire("aurora-mysql", "aurora", "secret"), SERVICE_CONFIG,
                                 role=WIRE_VALUES["role"], instance_id=INSTANCE)
    block_check = f"[ -e {_script('clone')} ] && cp {_script('clone')} got"
    fetch_check = "[[ $OUT == *'# dfr-end' ]] && printf '%s\\n' \"$OUT\" > got"
    for script in (small, large):
        payload = setup_cmd.packed(script)
        size = len(payload)
        if script is small:
            assert 800 <= size <= 1_300, size
            cuts: list[int] = list(range(size + 1))
        else:
            cuts = sorted({*range(0, size, 77), *range(size - 13, size + 1), size // 4, size // 2})
        runs = [(shell, _block_decoder(), block_check)]
        if shell_name == "bash":
            runs.append((shell, "set -o pipefail\n" + _fetch_decoder(), fetch_check))
        for number, (run_shell, decoder, check) in enumerate(runs):
            outcomes = _outcomes(run_shell, tmp_path / f"{len(script)}-{number}", payload, cuts, script, decoder,
                                 check)
            # Saved only when no character that carries data was cut: the whole, its newline gone,
            # or (macOS's base64; GNU's refuses it) its padding gone too.
            assert "DIFFERENT" not in outcomes.values(), outcomes
            assert set(outcomes) <= {n for n in cuts if _kept(payload, n)}, (decoder, sorted(outcomes))
            assert size in outcomes and size - 1 in outcomes


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("damage", ["a valid character changed", "a character base64 does not have"])
def test_a_damaged_payload_saves_nothing_and_says_so(tmp_path: Path, shell_name: str, damage: str) -> None:
    """One character changed in the middle of the packed text, to another of base64's or to one it
    does not have: gzip's check refuses it. The block saves nothing and prints NOTHING_CAME, status
    1, runs nothing; dfr-fetch says the script came incomplete and keeps the copy fetched before."""
    shell = shell_or_skip(shell_name)
    script = clone_from_host()
    payload = setup_cmd.packed(script)
    middle = len(payload) // 2
    while payload[middle] == "\n":
        middle += 1
    other = ("B" if payload[middle] == "A" else "A") if damage.startswith("a valid") else "#"
    (tmp_path / "host-out.packed").write_text(payload[:middle] + other + payload[middle + 1:])
    (tmp_path / "host-out").write_text(script)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "clone")
    done = paste(shell, tmp_path, home, _block("clone"))
    assert [line for line in done.stdout.splitlines() if line] == [NOTHING_CAME, "status 1"], done.stdout
    assert not (directory / _script("clone")).exists() and _nothing_ran(tmp_path)
    home = install(tmp_path / "fetch")
    earlier = f"main() {{\n  echo earlier\n}}\n{SCRIPT_END}\n"
    (home / "dfr-setup" / "dfr-clone.sh").write_text(earlier)
    fetched = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    assert fetched.returncode == 1
    # No error from the host: only that it came cut (rank 12 (1) of the benchmark review).
    assert fetched.stderr.splitlines() == _fail_screen(CUT, "run it again")
    assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == earlier


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("suffix", ["---Output truncated---", "XYZW"])
def test_a_whole_payload_with_something_after_it_is_one_outcome_for_both(tmp_path: Path, shell_name: str,
                                                                         suffix: str) -> None:
    """The whole packed text, then a line that is not of it (a marker Session Manager might add, or
    four more characters of base64's): the block and dfr-fetch agree, refusing it or saving the
    script byte for byte (which this machine's base64 and gunzip decide), never another text. The
    script is ``_host_script``: saved, the clone's block runs it to write the tools (rule 36)."""
    shell = shell_or_skip(shell_name)
    script = _host_script(tmp_path)
    (tmp_path / "host-out.packed").write_text(setup_cmd.packed(script) + suffix + "\n")
    (tmp_path / "host-out").write_text(script)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "clone")
    pasted = paste(shell, tmp_path, home, _block("clone"))
    block_saved = (directory / _script("clone")).exists()
    if block_saved:
        assert (directory / _script("clone")).read_text() == script
        assert [line for line in pasted.stdout.splitlines() if line] == ["new tools written", "new dfr-run clone",
                                                                         "status 3"]
    else:
        assert [line for line in pasted.stdout.splitlines() if line] == [NOTHING_CAME, "status 1"]
    home = install(tmp_path / "fetch")
    fetched = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    fetch_saved = (home / "dfr-setup" / "dfr-clone.sh").exists()
    assert fetch_saved == block_saved == (fetched.returncode == 0), (fetched.stderr, pasted.stdout)
    if fetch_saved:
        assert (home / "dfr-setup" / "dfr-clone.sh").read_text() == script


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_end_is_checked_on_what_unpacked(tmp_path: Path, shell_name: str) -> None:
    """``# dfr-end`` is the last line of the script unpacked, not of what crossed: the plain script
    as the answer to --packed (it says dfr-end, but does not unpack) saves nothing; a script that
    unpacked whole without that line is no script (the block keeps it to be read, runs nothing)."""
    shell = shell_or_skip(shell_name)
    script = clone_from_host()
    home = install(tmp_path)
    for answer, cut in ((script, False), (setup_cmd.packed(script.removesuffix(SCRIPT_END + "\n")), True)):
        (tmp_path / "host-out.packed").write_text(answer)
        (tmp_path / "host-out").write_text(script)
        done = shell_line(shell, tmp_path, home, fetch_command("clone").text)
        assert done.returncode == 1 and done.stderr.splitlines() == _fail_screen(CUT, "run it again")
        assert not (home / "dfr-setup" / "dfr-clone.sh").exists()
        pasted = paste(shell, tmp_path, tmp_path / "block", _block("clone"))
        assert [line for line in pasted.stdout.splitlines() if line] == [NOTHING_CAME, "status 1"]
        assert (tmp_path / "block" / "dfr-setup" / _script("clone")).exists() == cut


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, REHEARSAL])
def test_dfr_fetch_asks_an_older_host_again_plain(tmp_path: Path, shell_name: str, config: Optional[str]) -> None:
    """A host before --packed (argparse: unrecognized arguments, exit 2, nothing on stdout):
    dfr-fetch asks again without it, and the script comes as before, byte for byte. Two
    send-commands; the older host's error is not shown."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, config)
    script = clone_from_host()
    (tmp_path / "host-out").write_text(script)
    (tmp_path / "old-host").write_text(OLD_HOST)
    done = shell_line(shell, tmp_path, home, fetch_command("clone", config).text)
    assert done.returncode == 0 and done.stderr == "", done.stderr
    remote = "/usr/local/bin/dfr" if config is None else f"sudo -u dfr {BINARY} {config}"
    assert [json.loads(line)["commands"] for line in asked(tmp_path)] == [[f"{remote} setup clone --packed"],
                                                                           [f"{remote} setup clone"]]
    assert len([call for call in calls(tmp_path) if call.startswith("ssm send-command")]) == 2
    assert (home / "dfr-setup" / f"dfr-clone{_stem(config)}.sh").read_text() == script
    assert "unrecognized arguments" not in done.stdout


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_fetch_does_not_ask_again_for_another_error(tmp_path: Path, shell_name: str) -> None:
    """Only argparse's --packed error falls back: the host's own error (a configuration it refuses)
    is shown once, as the host printed it (its own screen), and nothing is asked a second time."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-err").write_text("\n".join(HOST_ERROR) + "\n")
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text)
    assert done.returncode == 1 and len(asked(tmp_path)) == 1
    assert done.stderr.splitlines() == HOST_ERROR


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form", BLOCK_FORMS)
def test_a_new_block_against_an_older_host_says_its_error_and_nothing_came(tmp_path: Path, shell_name: str,
                                                                           form: str) -> None:
    """A block newer than its host is refused on purpose (P6): the older host's argparse error
    (``--packed`` for the preparation's block, ``tools`` for the others, which ask setup tools
    since batch C), then NOTHING_CAME, status 1, nothing saved or run. It does not ask again plain:
    the guide says to copy the block from the host."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, form)
    error = OLD_HOST if form == "prepare" else OLD_HOST_TOOLS
    (tmp_path / "old-host").write_text(error)
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    done = paste(shell, tmp_path, home, _block(form), [WAIT_FAILED])
    assert [line for line in done.stdout.splitlines() if line] == [
        *(line for line in error.splitlines() if line), NOTHING_CAME, "status 1"], done.stdout
    assert done.stderr == "" and _called(tmp_path) == _session(form) and len(asked(tmp_path)) == 1
    assert not (directory / _script(form)).exists() and _nothing_ran(tmp_path)


def _without(tmp_path: Path, missing: str, extra: Sequence[tuple[str, str]] = ()) -> str:
    """A PATH with the tools the blocks, dfr-fetch and the stub use, but ``missing``; ``extra``:
    scripts of its own (name, text), a BusyBox-like base64."""
    tools = tmp_path / f"tools-without-{missing}"
    tools.mkdir()
    for name in ("awk", "base64", "bash", "cat", "chmod", "cmp", "cut", "date", "dirname", "env", "fold", "grep",
                 "gunzip", "head", "ls", "mkdir", "rm", "sed", "sh", "sort", "tail", "touch", "tr", "wc", "zsh"):
        found = shutil.which(name)
        if name != missing and found and name not in dict(extra):
            (tools / name).symlink_to(found)
    for name, text in extra:
        (tools / name).write_text(text)
        (tools / name).chmod(0o755)
    return str(tools)


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_block_in_a_shell_without_gunzip_says_so_and_nothing_came(tmp_path: Path, shell_name: str) -> None:
    """P1: a shell with every tool but gunzip: the block's first line says what to install, the
    fetch unpacks nothing, then NOTHING_CAME, status 1, nothing saved or run."""
    shell = shell_or_skip(shell_name)
    home = tmp_path / "home"
    directory = _admin_shell(tmp_path, home, "clone")
    (tmp_path / "host-out").write_text(_host_script(tmp_path))
    done = paste(shell, tmp_path, home, _block("clone"), path=_without(tmp_path, "gunzip"))
    out = [line for line in done.stdout.splitlines() if line]
    assert out[0] == "gunzip is missing: install gzip" and out[-2:] == [NOTHING_CAME, "status 1"], done.stdout
    assert not (directory / _script("clone")).exists() and _nothing_ran(tmp_path)


@pytest.mark.parametrize("missing", ["gunzip", "base64 --decode"])
def test_dfr_fetch_without_a_decoder_says_so_and_asks_nothing(tmp_path: Path, missing: str) -> None:
    """A shell whose base64 has no --decode (BusyBox's takes -d only) or that has no gunzip: dfr-fetch
    says what it needs before asking the host anything, exit 1 (one screen: the 2026-12-19 retest)."""
    shell = shell_or_skip("bash")
    home = install(tmp_path)
    busybox = ("base64", '#!/bin/sh\ncase "$1" in -d) exec /usr/bin/base64 -d;; esac\n'
                         'echo "base64: unrecognized option: $1" >&2; exit 1\n')
    path = _without(tmp_path, "gunzip") if missing == "gunzip" else _without(tmp_path, "-", [busybox])
    done = shell_line(shell, tmp_path, home, fetch_command("clone").text, env={"PATH": f"{tmp_path / 'bin'}:{path}"})
    assert done.returncode == 1 and calls(tmp_path) == []
    assert done.stderr.splitlines() == _fail_screen("refused: this shell has no gunzip or base64 --decode",
                                                    "install them, then run it again")
    # Through dfr-run: nothing ran, and no line to run it again, which would fail the same way
    # (A-C2 of batch A's review); exit 1.
    ran = shell_line(shell, tmp_path, home, run_command("clone").text, env={"PATH": f"{tmp_path / 'bin'}:{path}"})
    assert ran.returncode == 1 and calls(tmp_path) == []
    assert ran.stderr.splitlines() == _fail_screen("refused: this shell has no gunzip or base64 --decode",
                                                   "install them, then run it again", "./dfr-run clone")


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("block", ["earlier", "tools 4 prepare", "tools 4 tools-only"])
def test_older_blocks_get_the_refusal_and_run_nothing(tmp_path: Path, shell_name: str, block: str) -> None:
    """The tools-2 era's EARLIER_BLOCK and tools 4's bootstrap and tools-only blocks ask plain:
    against a preparation past SSM_SAFE they show the host's refusal (the block that writes this
    host's tools), then their own incomplete line; nothing of a script runs, no tool is written."""
    shell = shell_or_skip(shell_name)
    script, refusal = _wire_prepare(tmp_path)
    _refusing(tmp_path, script, refusal)
    lines = EARLIER_BLOCK if block == "earlier" else (
        TOOLS4 / ("block-prepare" if block.endswith("prepare") else "block-tools")).read_text().splitlines()
    home = tmp_path / "home"
    done = paste(shell, tmp_path, home, lines)
    shown = [line for line in done.stdout.splitlines() if line]
    assert [line for line in refusal.splitlines() if line][:2] == shown[:2], done.stdout
    assert all(line in shown for line in refusal.splitlines() if line)
    if block == "earlier":
        assert "dfr-setup.sh is incomplete" in shown
    else:
        assert shown[-2:] == ["nothing ran: no whole script came from the host", "status 1"]
    assert _called(tmp_path) == SESSION_MANAGER and asked(tmp_path)[0].count("--packed") == 0
    assert not (home / "dfr-setup" / "dfr-fetch").exists() and not (home / "dfr-setup" / "dfr-run").exists()


@pytest.mark.parametrize("shell_name", SHELLS)
def test_tools_4_against_the_refusal_keep_the_older_copy_and_offer_it(tmp_path: Path, shell_name: str) -> None:
    """P5, the whole screen of tools 4 (frozen from a34125c) asking a preparation past SSM_SAFE:
    the host's refusal, with the bootstrap block that writes the new tools, then dfr-fetch's came
    incomplete, nothing ran and the offer of the copy fetched before, which stays as it was."""
    shell = shell_or_skip(shell_name)
    script, refusal = _wire_prepare(tmp_path)
    _refusing(tmp_path, script, refusal)
    home = tmp_path / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True)
    for name in ("dfr-fetch", "dfr-run"):
        shutil.copy(TOOLS4 / name, directory / name)
        (directory / name).chmod(0o755)
    assert (directory / "dfr-run").read_text().splitlines()[1] == "# dfr-tools 4"
    earlier = ran_marker(script)
    (directory / "dfr-prepare.sh").write_text(earlier)
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run prepare")
    assert done.returncode == 1 and done.stdout == ""
    said = done.stderr.splitlines()
    assert said[:2] == ["", *refusal.splitlines()[:1]]
    assert said[1:1 + len(refusal.splitlines())] == refusal.splitlines()
    rest = said[1 + len(refusal.splitlines()):]
    assert rest[:4] == ["", "dfr-prepare.sh came incomplete: nothing saved; the host's error is above", "",
                        "nothing ran"], rest
    assert re.fullmatch(r"to run the copy fetched at \d\d:\d\d UTC instead:", rest[4]), rest
    assert rest[5:] == ["    " + run_command("prepare", local=True).text]
    assert (directory / "dfr-prepare.sh").read_text() == earlier
    assert [json.loads(line)["commands"] for line in asked(tmp_path)] == [["/usr/local/bin/dfr setup"]]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_5_with_a_dfr_fetch_4_gets_the_service_s_block_that_writes_it_again(tmp_path: Path,
                                                                                   shell_name: str) -> None:
    """P13: a rehearsal's tools-only paste wrote dfr-run 5 but left the service's dfr-fetch at 4.
    ``./dfr-run prepare`` for the service asks plain; past SSM_SAFE the refusal's block is the
    service's (no F=), and pasted it writes the service's dfr-fetch at 5 from the packed script."""
    shell = shell_or_skip(shell_name)
    script, refusal = _wire_prepare(tmp_path)
    _refusing(tmp_path, script, refusal)
    home = tmp_path / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True)
    shutil.copy(TOOLS4 / "dfr-fetch", directory / "dfr-fetch")
    (directory / "dfr-run").write_text(setup_cmd.run_script())
    for name in ("dfr-fetch", "dfr-run"):
        (directory / name).chmod(0o755)
    done = shell_line(shell, tmp_path, home, "cd ~/dfr-setup && ./dfr-run prepare")
    assert done.returncode == 1 and "came incomplete: nothing saved" in done.stderr
    assert [json.loads(line)["commands"] for line in asked(tmp_path)] == [["/usr/local/bin/dfr setup"]]
    lines = output.plain(done.stderr).splitlines()
    start = next(n for n, line in enumerate(lines) if output.COPY_FROM in line)
    end = next(n for n, line in enumerate(lines) if n > start and output.COPY_TO in line)
    block = [line.removeprefix("    ") for line in lines[start + 1:end]]
    assert block == admin_shell_setup(INSTANCE, REGION, "prepare") and not any(line.startswith("F=") for line in block)
    (tmp_path / "asked").unlink()
    pasted = paste(shell, tmp_path, home, block)
    assert (directory / "dfr-fetch").read_text() == setup_cmd.fetch_script(INSTANCE, REGION, SERVICE_CONFIG)
    assert (directory / "dfr-fetch").read_text().splitlines()[1] == f"# dfr-tools {TOOLS_VERSION}"
    assert (directory / "dfr-prepare.sh").read_text() == script
    assert [line for line in pasted.stdout.splitlines() if line][-1] == "status 2", pasted.stdout + pasted.stderr
    assert 'commands=["/usr/local/bin/dfr setup --packed"]' in asked(tmp_path)[0]


# --------------------------------------------------------------------------- tools 5 before batch E's names


# The tools' names made readable in batch E, old -> new: one name per use where one name had
# several (dfr-run's a and n; l, say's lead and the commands' line). "both": _SAY and _CMD. Since
# batch E's review (E-UX-6): dfr-fetch's ST is SSM_STATUS, the clone's word for Session Manager's
# state, and dfr-run's status code, the exit status it got (the scripts' aws and waited say code).
TOOLS_RENAMED: dict[str, dict[str, tuple[str, ...]]] = {
    "both": {"t": ("text",), "l": ("lead", "line"), "w": ("word",), "n": ("count",), "L": ("BLOCK",)},
    # EXIT_CODE, ONCE, headline and dfr-run's once went with the fetch's one screen (the 2026-12-19
    # retest, problems 17, 29 and 71).
    "dfr-fetch": {"NEW": ("NEW_FORM",), "C": ("COMMAND_ID",), "W": ("MESSAGE",), "ST": ("SSM_STATUS",),
                  "m": ("glyph",), "n": ("next",)},
    "dfr-run": {"a": ("arg", "state", "line", "answer"), "n": ("key",), "t": ("summary",), "c": ("cut",),
                "e": ("esc",), "z": ("off",), "s": ("script",), "f": ("fetcher",), "re": ("pattern",),
                "v": ("value",), "k": ("color",), "b": ("by_you",), "d": ("stamp",),
                "status": ("code",)},
}
# What the pieces pass each other and the tools' own words, which keep their names (STYLE rule 45):
# a block and dfr-run to dfr-fetch, dfr-run to a script, a person before ./dfr-run.
TOOLS_PROTOCOL = ("DFR_RUN", "DFR_COLOR", "DFR_TOOLS_ONLY", "NO_COLOR", "TERM", "TEARDOWN", "AWS_DEFAULT_OUTPUT",
                  "LC_ALL", "I", "R", "STEM", "FORM", "WORDS", "NAME", "RUN", "OUT", "ERR", "LIVE", "name", "yes",
                  "here", "own", "note", "form", "again", "fetched", "whole", "paint", "say", "mark",
                  "add", "show", "cmd", "live", "refused", "ask", "got", "run")
_IDENT = re.compile(r"[A-Za-z_]\w*")
_RUN_LOCALS = "  local name='' yes='' here='' "


# The words this host's dfr-run says that tools 5 said otherwise (re-test batch 2), this host's
# first: data the tools carry, not their protocol (STYLE rule 24), as the forms added since
# (TOOLS5_ADDED). The new words are checked where RUN_SUMMARIES and the heading are read (the
# clone's and the bootstrap's runs above, test_admin_shell_sections).
TOOLS5_WORDS = (
    (setup_cmd.RUN_SUMMARIES["prepare"], "it creates what is not there: the Kinesis stream, the CDC role and "
     "stream, the host's base policy, (MySQL) the clone's parameter group"),
    (setup_cmd.RUN_SUMMARIES["clone"], "it creates: the clone and its instance (they cost from now on), its own "
     "admin user secret, the host's target policy, a security group if the host cannot reach the clone; it pins "
     "cutover_at and writes the host's config.d/50-clone.yaml"),
    ("(NAME=value in front of ./dfr-run changes one)", "(NAME=value before ./dfr-run changes one)"),
)


def _tools(which: str) -> dict[str, str]:
    """dfr-fetch and dfr-run: tools 5 frozen before the rename (``before``), or this host's in
    tools 5's words (``TOOLS5_WORDS``)."""
    if which == "before":
        return {name: (TOOLS5 / name).read_text() for name in ("dfr-fetch", "dfr-run")}
    run = setup_cmd.run_script()
    for new, old in TOOLS5_WORDS:
        assert run.count(new) == 1, new                         # a pair never goes stale
        run = run.replace(new, old)
    return {"dfr-fetch": setup_cmd.fetch_script(INSTANCE, REGION), "dfr-run": run}


def _assignments(line: str) -> dict[str, str]:
    """A ``local`` line's names, each with what it is set to (``=''``, ``=0``, ``=()``, ``=`` or none)."""
    return {found.group(1): found.group(2) or "" for found in re.finditer(r"(\w+)(=\S*)?", line.split("local ", 1)[1])}


def test_the_tools_differ_from_tools_5_in_their_names_and_screens_only() -> None:
    """Batch E's rename (STYLE rule 45) changed the tools' names (TOOLS_RENAMED); tools 6 (the
    screen redesign of 2026-12-18, G04, and its retest of 2026-12-19, problems 17, 29 and 71)
    their screens: dfr-fetch's live line names the form, its line under dfr-run is one dfr-run
    shows or logs, and every failure of the fetch is one screen of dfr-fetch's own (``fail``), so
    dfr-fetch is no longer tools 5's line for line. What stays: dfr-run keeps its local line's
    names, renamed, with what each is set to (``esc`` unset and ``cut=''`` before it, ShellCheck's
    SC1007 and COPY-2), and every name the pieces pass each other (``TOOLS_PROTOCOL``) that tools
    5 had is in both tools still (``asks`` is tools 6's: the script asks itself, so its log gets the
    ended line; ``tint=''`` before it, SC1007); the version line is TOOLS_VERSION, 6. That they
    behave as tools 5 did is test_tools_5_from_before_the_rename_run_this_host_s_scripts_alike's."""
    before, now = _tools("before"), _tools("now")
    assert TOOLS_VERSION == 6
    run = now["dfr-run"].split("\n")
    assert run[1] == "# dfr-tools 6" and now["dfr-fetch"].split("\n")[1] == "# dfr-tools 6"
    [local] = [line for line in run if line.startswith(_RUN_LOCALS)]
    assert _assignments(local) == {"name": "=''", "yes": "=''", "here": "=''", "arg": "", "count": "=0",
                                   "state": "", "line": "", "key": "", "value": "", "color": "",
                                   "by_you": "", "answer": "", "summary": "=''", "own": "=()", "code": "=0",
                                   "cut": "=''", "esc": "", "off": "=''", "got": "=''", "tint": "=''",
                                   "asks": "="}, local
    for tool in ("dfr-run", "dfr-fetch"):
        gone = {name for name in TOOLS_PROTOCOL
                if name in _IDENT.findall(before[tool]) and name not in _IDENT.findall(now[tool])}
        # dfr-fetch's "fetched" was a word of its old line "nothing was fetched", not a name.
        assert gone == ({"fetched"} if tool == "dfr-fetch" else set()), (tool, gone)


@dataclass(frozen=True)
class _Tools5Case:
    """One run of the tools: the line a person pastes in ~/dfr-setup, its exit status and a part
    of what it prints (so that both tools doing nothing alike cannot pass), the stub aws's arms
    before Session Manager's, what the host prints (``host-out``, ``host-err``, a host before
    --packed), a copy of dfr-clone.sh fetched before, the environment, what is typed in a terminal
    (stdin a pseudo-terminal) or None."""
    line: str
    code: int
    said: str
    arms: tuple[str, ...] = ()
    host_out: Optional[str] = None
    host_err: Optional[str] = None
    old_host: bool = False
    copy: Optional[str] = None
    env: tuple[tuple[str, str], ...] = ()
    typed: Optional[str] = None


def _account() -> tuple[str, ...]:
    """The harness's defaults for the scripts' own aws calls, but its Session Manager answers (the
    clone's reach of the host): the stub's are dfr-fetch's (``_stub``)."""
    from .setup_harness import DEFAULTS

    return tuple(arm for arm in DEFAULTS if not re.match(r'"ssm |\*"--query (Status|Standard)', arm))


def _stream_answers() -> tuple[str, ...]:
    """The account of a stream's run: a FAILED stream to delete (DELETE_FAILED=yes), the new one
    ACTIVE at once (no wait), and the harness's defaults."""
    from .test_setup_forms import CREATED, into, listed

    return (listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")), into("old1"), CREATED[0],
            "*\"dsql get-stream\"*\"--query status\"*) echo ACTIVE;;", *_account())


def _unmarked(script: str) -> str:
    """``script`` without its dfr-asks mark, as a host before the 2026-12-18 redesign printed it
    (the teardown's, G11; the clone's in ran_marker): with it, dfr-run 6 lets the script preview
    and ask, tools 5 show their own view."""
    mark = f"\n{setup_cmd.ASKS_MARK}\n"
    assert script.count(mark) == 1
    return script.replace(mark, "\n", 1)


def _tools5_case(name: str) -> _Tools5Case:
    from dsql_fallback_replicator.cli import setup_forms

    from .test_setup_forms import ACCOUNT, record

    stream = setup_forms.render_stream(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    clone = ran_marker(clone_from_host())
    skewed = (f'"ssm send-command"*) printf "\\nAn error occurred (InvalidSignatureException) when calling the '
              f'SendCommand operation: {CLOCK_ERRORS[0]}\\n" >&2; exit 254;;')
    refused = f'"ssm send-command"*) {denied("ssm:SendCommand")};;'
    cases = {
        "the stream, fetched packed and run": _Tools5Case(
            "./dfr-run stream --yes", 0, "CDC stream ready: newstream1", _stream_answers(), stream,
            env=(("DELETE_FAILED", "yes"),)),
        "the teardown without a terminal": lambda: _Tools5Case(
            "./dfr-run teardown", 2, "dry run: nothing changed (no terminal to ask in)", (*ACCOUNT, *_account()),
            _unmarked(setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record()))),
        "a whole fetch, dfr-fetch alone": _Tools5Case("./dfr-fetch clone", 0, "saved as dfr-clone.sh (complete)",
                                                      host_out=clone),
        "a host before --packed": _Tools5Case("./dfr-fetch clone", 0, "saved as dfr-clone.sh", host_out=clone,
                                              old_host=True),
        "expired credentials, dfr-fetch": _Tools5Case("./dfr-fetch clone", 3, EXPIRED_SAID,
                                                      (REFUSED,)),
        "expired credentials, dfr-run": _Tools5Case("./dfr-run clone", 1, "renew this shell's AWS credentials",
                                                    (REFUSED,)),
        "a clock AWS refuses": _Tools5Case("./dfr-run clone", 1, "this shell's clock is off", (skewed,)),
        "a denied action, dfr-fetch": _Tools5Case("./dfr-fetch clone", 3, "error: ssm:SendCommand denied", (refused,)),
        "a denied action, dfr-run": _Tools5Case("./dfr-run clone", 1, "once this shell's credentials allow it",
                                                (refused,)),
        "a form the host does not have": lambda: _Tools5Case("./dfr-run nosuch", 2, "the host has no form nosuch",
                                                             host_err=no_such_form("nosuch")),
        "a form whose text is no script": _Tools5Case(f"./dfr-fetch {NEW_FORM}", 2, "is no admin shell script",
                                                      host_out=NOT_A_SCRIPT),
        "Pending, dfr-fetch": _Tools5Case("./dfr-fetch clone", 1, "the host does not answer",
                                          tuple(_state("Pending")), ""),
        "Pending, dfr-run": _Tools5Case("./dfr-run clone", 1, "once the host answers", tuple(_state("Pending")), ""),
        "InProgress, dfr-run": _Tools5Case("./dfr-run clone", 1, "did not finish the script", tuple(_state("InProgress")),
                                           clone_from_host()[:3000]),
        "the host's error, dfr-fetch": _Tools5Case("./dfr-fetch clone", 1, HOST_ERROR[0],
                                                   host_out=clone_from_host()[:3000], host_err="\n".join(HOST_ERROR)),
        "the host's error, dfr-run": _Tools5Case("./dfr-run clone", 1, HOST_ERROR[0], host_out=clone_from_host()[:3000],
                                                 host_err="\n".join(HOST_ERROR)),
        "a cut copy and the copy fetched before": _Tools5Case("./dfr-run clone", 1, CUT,
                                                              host_out=clone_from_host()[:3000], copy=clone),
        "the dry run, values set by you": _Tools5Case(
            "./dfr-run clone", 2, "(set by you)", host_out=clone,
            env=(("FALLBACK_CLUSTER", "app fallback"), ("SOURCE_CLUSTER", "s" * 60))),
        "yes typed": _Tools5Case("./dfr-run clone", 0, "RAN REGION=", host_out=clone, typed="yes\n"),
        "no typed": _Tools5Case("./dfr-run clone", 0, "yes was not typed", host_out=clone, typed="no\n"),
        "the copy here, --local": _Tools5Case("./dfr-run clone --local --yes", 0, "the copy fetched at", copy=clone),
        "no copy here, --local": _Tools5Case("./dfr-run clone --local --yes", 1, "dfr-clone.sh is not here"),
        "a cut copy here, --local": _Tools5Case("./dfr-run clone --local --yes", 1, "dfr-clone.sh is incomplete",
                                                copy=clone[:500]),
        "a form these tools do not know": _Tools5Case(f"./dfr-run {NEW_FORM}", 0, "does not know what it creates",
                                                      host_out=new_form_script(), typed="yes\n"),
        "a stem with no dfr-fetch": _Tools5Case("./dfr-run clone-rehersal", 1, "./dfr-fetch-rehersal is not here"),
        "dfr-run's usage": _Tools5Case("./dfr-run CLONE", 2, "usage: ./dfr-run NAME"),
        "dfr-fetch's usage": _Tools5Case("./dfr-fetch clone stream", 2, "usage: ./dfr-fetch FORM"),
    }
    case = cases[name]
    return case() if callable(case) else case


TOOLS5_CASES = ["the stream, fetched packed and run", "the teardown without a terminal", "a whole fetch, dfr-fetch alone",
                "a host before --packed", "expired credentials, dfr-fetch", "expired credentials, dfr-run",
                "a clock AWS refuses", "a denied action, dfr-fetch", "a denied action, dfr-run",
                "a form the host does not have", "a form whose text is no script",
                "Pending, dfr-fetch", "Pending, dfr-run", "InProgress, dfr-run", "the host's error, dfr-fetch",
                "the host's error, dfr-run", "a cut copy and the copy fetched before",
                "the dry run, values set by you", "yes typed", "no typed", "the copy here, --local",
                "no copy here, --local", "a cut copy here, --local", "a form these tools do not know",
                "a stem with no dfr-fetch", "dfr-run's usage", "dfr-fetch's usage"]
# The failures of the fetch, whose screens are redesigned since tools 5 (the 2026-12-19 retest,
# problems 17, 29 and 71: one line 1, one tagged next:, no "nothing ran", no offer of the copy
# fetched before), and an action AWS denied, named since the retest of 2026-12-23: their exit
# status, calls, requests and files stay tools 5's.
TOOLS5_REDESIGNED = {"expired credentials, dfr-fetch", "expired credentials, dfr-run", "a clock AWS refuses",
                     "a denied action, dfr-fetch", "a denied action, dfr-run",
                     "a form the host does not have", "a form whose text is no script", "Pending, dfr-fetch",
                     "Pending, dfr-run", "InProgress, dfr-run", "the host's error, dfr-fetch",
                     "the host's error, dfr-run", "a cut copy and the copy fetched before"}
# What differs between two runs a minute apart: the clock (a copy's fetch time, the log's stamp,
# the time a skewed clock reads).
_CLOCK = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d UTC|\d\d:\d\d UTC")


def _run_tools(shell: str, root: Path, which: str, case: _Tools5Case) -> tuple[object, ...]:
    """``case`` with ``which`` tools in ~/dfr-setup under ``root``: the exit status, stdout, stderr,
    the aws calls, what each send-command asked, and every file left in ~/dfr-setup but the tools
    themselves, the clock masked."""
    home = root / "home"
    directory = home / "dfr-setup"
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in _tools(which).items():
        (directory / name).write_text(text)
        (directory / name).chmod(0o755)
    if case.copy is not None:
        (directory / "dfr-clone.sh").write_text(case.copy)
    for name, text in (("host-out", case.host_out), ("host-err", case.host_err)):
        if text is not None:
            (root / name).write_text(text)
    if case.old_host:
        (root / "old-host").write_text(OLD_HOST)
    line = f"cd ~/dfr-setup && {case.line}"
    if case.typed is None:
        done = shell_line(shell, root, home, line, case.arms, dict(case.env))
    else:
        assert case.arms == ()
        done = in_terminal(shell, root, home, line, case.typed, dict(case.env))
    files = {path.name: _CLOCK.sub("<clock>", path.read_text()) for path in sorted(directory.iterdir())
             if path.name not in ("dfr-fetch", "dfr-run")}
    return (done.returncode, *(_CLOCK.sub("<clock>", _tools5_forms(text.replace(str(root), "<root>"), which))
                               for text in (done.stdout, done.stderr)), calls(root), asked(root), files)


# The forms added since tools 5 (batch F's access): this host's tools name them in their usage and
# their next:, the one difference the comparison leaves out (where a line wraps, too).
TOOLS5_ADDED = tuple(form for form in FETCH_FORMS if form not in ("prepare", "clone", "stream", "teardown"))


def _without_added(tools: str) -> str:
    """The tools' source without the forms added since tools 5 (``TOOLS5_ADDED``): their summary
    arm in dfr-run, their arm in dfr-fetch's case, their word in the usages and the next: lines.
    The forms are data the tools carry, not the protocol tools 5 share (STYLE rule 24)."""
    lines = []
    for line in tools.split("\n"):
        if any(re.match(rf"\s+{form}\) summary=", line) for form in TOOLS5_ADDED):
            continue
        for form in TOOLS5_ADDED:
            line = re.sub(rf"(clone,? ){form}(,? )", r"\1", line.replace(f"|1:{form}|", "|"))
        lines.append(line)
    return "\n".join(lines)


def _tools5_forms(text: str, which: str) -> str:
    if which != "before":
        for form in TOOLS5_ADDED:
            text = re.sub(rf"(clone,?\s+){form}(,?\s+)", r"\1", text)
    # A usage is one paragraph: its words, wherever the longer list wrapped it.
    return re.sub(r"usage: [^\n]*(?:\n(?!\n)[^\n]*)*", lambda found: " ".join(found.group(0).split()), text)


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("name", TOOLS5_CASES)
def test_tools_5_from_before_the_rename_run_this_host_s_scripts_alike(tmp_path: Path, shell_name: str,
                                                                      name: str) -> None:
    """An admin shell that holds tools 5 of 1be2857 (before batch E's names, STYLE rule 45) and one
    with this host's, against the same host and account: every screen, exit status, aws call,
    request to the host and file left in ~/dfr-setup (NAME.log, the saved script) byte for byte
    the same, the clock aside. A whole fetch and run, the teardown's plan, every failure of
    dfr-fetch's own (a refusal, a skewed clock, a denied action, no such form, no script, no
    answer, not done, the host's error) as dfr-fetch and through dfr-run, the question, the dry
    run with values set by you, --local, a form they do not know, the usages. The failures of the
    fetch (``TOOLS5_REDESIGNED``) alike but for their screens, which are this host's."""
    shell = shell_or_skip(shell_name)
    case = _tools5_case(name)
    runs = [_run_tools(shell, tmp_path / which, which, case) for which in ("before", "now")]
    if name in TOOLS5_REDESIGNED:
        assert (runs[0][0], *runs[0][3:]) == (runs[1][0], *runs[1][3:])
    else:
        assert runs[0] == runs[1]
    code, out, err = runs[1][:3]
    assert code == case.code and case.said in " ".join((out + err).split()), (code, out, err)


@pytest.mark.parametrize("shell_name", SHELLS)
def test_tools_5_run_the_access_script_as_a_form_they_do_not_know(tmp_path: Path, shell_name: str) -> None:
    """Batch F's access (G2-A): tools 5 of 1be2857 know no access form, and need not. ``./dfr-run
    access`` there fetches the host's access script, says it does not know what it creates
    (``NEW_FORM_SUMMARY``), shows its values and, without a terminal, runs nothing (exit 2); on a
    terminal it asks ``Type yes`` and runs only after yes."""
    import copy

    from dsql_fallback_replicator.cli import setup_access
    from dsql_fallback_replicator.config.model import ReplicatorConfig

    from .conftest import _MINIMAL

    shell = shell_or_skip(shell_name)
    data = copy.deepcopy(_MINIMAL)
    data["target"].update(host="reporting-db.cluster-c1a2b3c4d5e6.ap-northeast-2.rds.amazonaws.com",
                          existing="reporting-db")
    data["baseline"] = {"mode": "snapshot"}
    access = setup_access.render_access(ReplicatorConfig.model_validate(data), SERVICE_CONFIG, role="dfr-host",
                                        instance_id=INSTANCE, host_groups=["sg-0ccc3333dddd4444e"])
    code, out, err = _run_tools(shell, tmp_path / "dry", "before", _Tools5Case("./dfr-run access", 2, "",
                                                                                host_out=access))[:3]
    said = " ".join((out + err).split())  # type: ignore[operator]
    assert code == 2 and "dry run: nothing ran" in said, (code, out, err)
    assert " ".join(setup_cmd.NEW_FORM_SUMMARY.replace("$script", "dfr-access.sh").split()) in said, said
    assert "TARGET=" in said
    title = access.splitlines()[1]
    script = new_form_script().replace(NEW_TITLE, title)
    for typed, ran in (("no\n", False), ("yes\n", True)):
        code, out, err = _run_tools(shell, tmp_path / typed.strip(), "before",
                                    _Tools5Case("./dfr-run access", 0, "", host_out=script, typed=typed))[:3]
        assert code == 0 and "Type yes to run dfr-access.sh" in str(out) + str(err), (code, out, err)
        assert ("RAN REGION=" in str(out)) is ran, (code, out, err)


@pytest.mark.parametrize("shell_name", SHELLS)
def test_these_tools_run_an_earlier_host_s_script_as_tools_5_did(tmp_path: Path, shell_name: str) -> None:
    """The other way round: a stream script a 1be2857 host printed (tools5/dfr-stream.sh, its
    helpers' one-letter names), run with --local by tools 5 of then and by this host's: the same
    screen, NAME.log and exit status; and on a terminal (colors, the live line, DFR_COLOR passed
    on) the same screen too."""
    from .test_admin_shell_sections import _terminal

    shell = shell_or_skip(shell_name)
    script = (TOOLS5 / "dfr-stream.sh").read_text()
    assert "STEP_AT=$SECONDS B=" in script and script.endswith(SCRIPT_END + "\n")
    case = _Tools5Case("./dfr-run stream --yes --local", 0, "CDC stream ready: newstream1", _stream_answers(),
                       env=(("DELETE_FAILED", "yes"),))
    runs = []
    for which in ("before", "now"):
        root = tmp_path / which
        (root / "home" / "dfr-setup").mkdir(parents=True)
        (root / "home" / "dfr-setup" / "dfr-stream.sh").write_text(script)
        runs.append(_run_tools(shell, root, which, case))
    assert runs[0] == runs[1] and runs[1][0] == 0 and case.said in runs[1][1], runs[1]
    assert "stream.log" in runs[1][-1]
    screens = []
    for which in ("before", "now"):
        root = tmp_path / f"{which}-terminal"
        home = root / "home"
        (home / "dfr-setup").mkdir(parents=True)
        for name, text in {**_tools(which), "dfr-stream.sh": script}.items():
            (home / "dfr-setup" / name).write_text(text)
            (home / "dfr-setup" / name).chmod(0o755)
        stub = _stub(root, _stream_answers())
        env = {**os.environ, "HOME": str(home), "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}",
               "TERM": "xterm-256color", "DELETE_FAILED": "yes"}
        env.pop("NO_COLOR", None)
        screen, status = _terminal(home / "dfr-setup", env, ["stream", "--yes", "--local"])
        screens.append((status, _CLOCK.sub("<clock>", screen), calls(root),
                        _CLOCK.sub("<clock>", (home / "dfr-setup" / "stream.log").read_text())))
    assert screens[0] == screens[1] and screens[1][0] == 0, screens[1]
    assert "\x1b[" in screens[1][1] and "\x1b[" not in screens[1][3]


@pytest.mark.parametrize("shell_name", SHELLS)
def test_a_long_stem_s_blocks_save_the_script_as_it_is(tmp_path: Path, shell_name: str) -> None:
    """P12: the bootstrap, clone and tools-only blocks of a stem of 48 (WIDEST) save the host's
    script byte for byte: the S= line broken before gunzip and its file on a line of its own."""
    shell = shell_or_skip(shell_name)
    for form in ("prepare", "clone", "tools"):
        root = tmp_path / form
        _admin_shell(root, root / "home", form)
        (root / "host-out").write_text(_host_script(root))
        done = paste(shell, root, root / "home", _block(form, WIDEST))
        assert done.stderr == "", done.stderr
        assert (root / "home" / "dfr-setup" / _script(form, WIDEST)).read_text() == _host_script(root)
        assert asked(root)[0].count(f"{WIDEST} setup") == 1


# --------------------------------------------------------------------------- a form a newer host adds (Q2, b)


# A form these tools do not know, as a later host may add one (batch F's access was one; this word
# is no version's): dfr-fetch and dfr-run take any one word of lower-case letters, and the host's
# argparse decides.
NEW_FORM = "replica"
NEW_TITLE = ("# dsql-fallback-replicator 0.2.0: the replica of the existing database for "
             "/etc/dsql-fallback-replicator/config.yaml")


def new_form_script(status: int = 0) -> str:
    """The script of a form a newer host adds, as that host prints it: its title on line 2, its
    values from REGION= (dfr-run's view), a line that says it ran with them, its exit status."""
    return "\n".join(["#!/usr/bin/env bash", NEW_TITLE, f'REGION="${{REGION:-{REGION}}}"', 'TARGET="${TARGET:-app-db}"',
                      "exec 3>&2", "set -euo pipefail", "main() {", '  echo "RAN REGION=$REGION TARGET=$TARGET"', f"  exit {status}",
                      "}", SCRIPT_END]) + "\n"


def no_such_form(form: str, config: str = SERVICE_CONFIG) -> str:
    """What this version's host prints on stderr for ``dfr setup FORM --packed`` when it has no form
    FORM, as dfr-fetch asks it (the wrapper's dfr, or the program with a rehearsal's file):
    argparse's invalid choice, exit 2, nothing on stdout. A host older than --packed says the same:
    argparse checks the form before it finds the option it does not know."""
    import io

    from dsql_fallback_replicator.cli.main import main

    out, err = io.StringIO(), io.StringIO()
    with pytest.MonkeyPatch.context() as patch:
        if config == SERVICE_CONFIG:
            patch.setenv("DFR_WRAPPER", "1")
        else:
            patch.delenv("DFR_WRAPPER", raising=False)
        patch.delenv("NO_COLOR", raising=False)
        patch.setattr("sys.stdout", out)
        patch.setattr("sys.stderr", err)
        with pytest.raises(SystemExit) as caught:
            main([config, "setup", form, "--packed"])
    assert caught.value.code == 2 and out.getvalue() == "", out.getvalue()
    assert f"\nerror: argument FORM: invalid choice: '{form}'\n" in err.getvalue(), err.getvalue()
    return err.getvalue()


def _remote(config: Optional[str]) -> str:
    return "/usr/local/bin/dfr" if config in (None, SERVICE_CONFIG) else f"sudo -u dfr {BINARY} {config}"


# dfr-fetch's and dfr-run's next: when the host has no such form, or what came is no script.
FORMS_STEP = "next: [admin shell] run it as prepare, clone, access, stream or teardown:"


def forms_step(tool: str, stem: str = "") -> list[str]:
    """dfr-fetch's or dfr-run's own next: when the host has no such form, or what came is no
    script: the forms it knows, and the line with ``<form>`` in it, the stem kept (F3 of the
    generic forms' review: an admin-shell step, not a second host one), tagged and on one line
    (the 2026-12-19 retest); not the clone's, a billable script, as it was (its second review)."""
    again = f"./dfr-fetch{stem} <form>" if tool == "dfr-fetch" else f"./dfr-run <form>{stem}"
    return [FORMS_STEP, f"    cd ~/dfr-setup && {again}"]


# What the render check finds on the whole screen of a form the host refused: nothing. The host's
# own error's next: names dfr setup --help, a host command, and since the screen redesign says so
# itself ("next: [host] see its options:", HOST_NEXT), so the admin shell's check takes it as the
# host's; dfr-fetch's and dfr-run's own lines add nothing.
HOST_HELP: list[str] = []
HOST_NEXT = "next: [host] see its options:"


def host_help(config: Optional[str]) -> list[str]:
    """``HOST_HELP`` for the host's refusal of ``config``: a rehearsal's file next to the service's
    is that name's context, so its next: is ``dfr --config NAME setup --help`` (the review of batch
    D, D-C3), the one host command on the screen as the service's is, tagged [host] as it is."""
    return HOST_HELP


def host_next(config: Optional[str]) -> list[str]:
    """The host's own next: in its refusal of ``config``: tagged [host], with its command."""
    from dsql_fallback_replicator import runnable

    name = runnable.file_context(config) if config else None
    return [HOST_NEXT, f"    dfr {'' if name is None else f'--config {name} '}setup --help"]
# A whole text a later host's form could print that is no script (as dfr setup sql's is).
NOT_A_SCRIPT = "-- the database roles and grants, for its owner\nGRANT SELECT ON app.orders TO dfr;\n"


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, REHEARSAL])
def test_dfr_fetch_gets_a_form_it_does_not_know_from_a_host_that_has_it(tmp_path: Path, shell_name: str,
                                                                        config: Optional[str]) -> None:
    """A form these tools do not know is asked as a known one (``dfr setup FORM --packed``), saved
    byte for byte once it came whole, and shown as one: the values, its less line under next: and
    its run line under then:."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, config)
    script = new_form_script()
    (tmp_path / "host-out").write_text(script)
    stem = _stem(config)
    done = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{stem} {NEW_FORM}")
    assert done.returncode == 0 and done.stderr == "", done.stderr
    assert host_command(home) == f"{_remote(config)} setup {NEW_FORM} --packed" and len(asked(tmp_path)) == 1
    name = f"dfr-{NEW_FORM}{stem}.sh"
    assert sorted(p.name for p in (home / "dfr-setup").glob("dfr-*.sh")) == [name]
    assert (home / "dfr-setup" / name).read_text() == script
    lines = done.stdout.splitlines()
    assert lines[:4] == ["", f"dfr-fetch: dfr setup {NEW_FORM} on {INSTANCE} ({REGION}),",
                         f"saved as {name} (complete)", ""]
    assert lines[4:-5] == [f'REGION="${{REGION:-{REGION}}}"', 'TARGET="${TARGET:-app-db}"']
    assert lines[-5:] == ["", "next: read it:", f"    less ~/dfr-setup/{name}", "then: run that copy:",
                          f"    cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem} --local"]
    assert printed_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []


def _our_part(said: list[str], form: str) -> list[str]:
    """dfr-fetch's own lines, from ``error: the host has no form FORM`` (the host's error is not
    shown since the 2026-12-19 retest: its next: is a host command)."""
    return said[said.index(f"error: the host has no form {form}"):]


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, REHEARSAL])
@pytest.mark.parametrize("form, host", [(NEW_FORM, "this"), (NEW_FORM, "before --packed"), ("alarms", "this")])
def test_a_form_the_host_does_not_have_saves_nothing_and_names_the_forms_it_knows(
        tmp_path: Path, shell_name: str, config: Optional[str], form: str, host: str) -> None:
    """The host's argparse refuses a form it does not have (a host older than the form, a typo, the
    removed alarm form, D48): ``error: the host has no form FORM`` and the forms it knows under
    next: (this configuration's dfr-fetch); exit 2 (a usage error), nothing saved, a copy fetched
    before as it was. A host older than --packed says the same (argparse checks the form first):
    dfr-fetch does not ask it again plain. The host's error is not shown (the 2026-12-19 retest):
    its next: is a host command."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, config)
    stem = _stem(config)
    name = f"dfr-{form}{stem}.sh"
    earlier = f"main() {{\n  echo earlier\n}}\n{SCRIPT_END}\n"
    (home / "dfr-setup" / name).write_text(earlier)
    refusal = no_such_form(form, config or SERVICE_CONFIG)
    (tmp_path / ("old-host" if host == "before --packed" else "host-err")).write_text(refusal)
    done = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{stem} {form}")
    assert done.returncode == 2 and done.stdout == "", done.stderr
    assert done.stderr.splitlines() == [f"error: the host has no form {form}", "", *forms_step("dfr-fetch", stem)]
    assert printed_problems(done.stderr) == []
    assert rendered_problems(refusal, here="admin shell") == host_help(config)
    assert rendered_problems(done.stderr, here="admin shell") == []
    lines = refusal.splitlines()
    assert lines[lines.index(HOST_NEXT):lines.index(HOST_NEXT) + 2] == host_next(config), refusal
    assert (home / "dfr-setup" / name).read_text() == earlier
    assert sorted(p.name for p in (home / "dfr-setup").glob("dfr-*.sh")) == [name]
    assert [json.loads(line)["commands"] for line in asked(tmp_path)] == [[f"{_remote(config)} setup {form} --packed"]]


@pytest.mark.parametrize("config", [None, REHEARSAL])
def test_the_longest_form_it_takes_is_one_aws_and_the_host_s_error_take_whole(tmp_path: Path,
                                                                             config: Optional[str]) -> None:
    """F4 of the generic forms' review: a form of FORM_MAX letters keeps send-command's comment
    within the 100 characters AWS takes, and the host's refusal keeps its name on the invalid
    choice line (no_such_form checks it), so dfr-fetch says the host has no such form; one letter
    more is the usage, with no AWS call (MALFORMED_FORMS)."""
    longest = "b" * setup_cmd.FORM_MAX
    home = install(tmp_path, config)
    stem = _stem(config)
    (tmp_path / "host-err").write_text(no_such_form(longest, config or SERVICE_CONFIG))
    done = shell_line(shell_or_skip("bash"), tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{stem} {longest}")
    assert done.returncode == 2 and _our_part(done.stderr.splitlines(), longest)[-2:] == forms_step("dfr-fetch", stem)
    [sent] = [call for call in calls(tmp_path) if call.startswith("ssm send-command")]
    comment = re.search(r"--comment (.*) --parameters ", sent)
    assert comment and comment[1] == f"dsql-fallback-replicator: dfr setup {longest} --packed", sent
    assert len(comment[1]) <= 100 and len(comment[1].removesuffix(" --packed")) <= 100


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("form, error, out", [
    ("stream", "invalid choice: 'stream'", ""),            # a known form: the line it always had
    ("stream", "", NOT_A_SCRIPT),                           # a known form's whole text without dfr-end
    (NEW_FORM, "invalid choice: 'replicax'", ""),          # another word refused
    (NEW_FORM, "\n".join(HOST_ERROR), ""),                  # the host's own error
    (NEW_FORM, "", "cut"),                                  # a cut answer
])
def test_only_the_host_s_refusal_of_a_form_it_does_not_know_is_no_such_form(tmp_path: Path, shell_name: str,
                                                                             form: str, error: str, out: str) -> None:
    """Every other failure keeps its screen, for a known form and a form it does not know alike:
    the host's error as it printed it when it wrote one, else CUT with the line again (the
    2026-12-19 retest), exit 1; a known form that the host refuses (a host older than it), or
    whose text came whole without its last line, too. A cut is a packed text cut short, which does
    not unpack."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    if out == "cut":
        packed = setup_cmd.packed(new_form_script())
        (tmp_path / "host-out.packed").write_text(packed[:len(packed) // 2] + "\n")
        out = new_form_script()
    (tmp_path / "host-out").write_text(out)
    (tmp_path / "host-err").write_text(f"error: argument FORM: {error}\n" if error.startswith("invalid choice") else error)
    done = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch {form}")
    assert done.returncode == 1 and done.stdout == ""
    host = (tmp_path / "host-err").read_text().splitlines()
    assert done.stderr.splitlines() == (host if error else _fail_screen(CUT, "run it again", f"./dfr-fetch {form}"))
    assert "has no form" not in done.stderr and "admin shell script" not in done.stderr
    assert not (home / "dfr-setup" / f"dfr-{form}.sh").exists()


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, REHEARSAL])
@pytest.mark.parametrize("note", ["", "note: dfr setup access prints the grants for the database's owner\n"])
def test_a_form_whose_whole_text_is_no_script_is_said_so(tmp_path: Path, shell_name: str, config: Optional[str],
                                                         note: str) -> None:
    """A later host's form for its own operator (as this host's sql is): its text unpacked whole,
    without the last line, a note of the host's above it or none (F2 of the generic forms'
    review: it came whole, nothing is above to read). dfr-fetch says it is no admin shell script,
    with the clone's line (the host's note not shown: the 2026-12-19 retest); exit 2, nothing
    saved, a copy fetched before as it was. dfr-run: the same with its own line, exit 2, nothing
    logged."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, config)
    stem = _stem(config)
    directory = home / "dfr-setup"
    name = f"dfr-{NEW_FORM}{stem}.sh"
    earlier = f"main() {{\n  echo earlier\n}}\n{SCRIPT_END}\n"
    (directory / name).write_text(earlier)
    (tmp_path / "host-out").write_text(NOT_A_SCRIPT)
    (tmp_path / "host-err").write_text(note)
    said = [f"error: {NEW_FORM} is no admin shell script", ""]
    fetched = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{stem} {NEW_FORM}")
    assert fetched.returncode == 2 and fetched.stdout == "", fetched.stderr
    assert fetched.stderr.splitlines() == [*said, *forms_step("dfr-fetch", stem)]
    assert (directory / name).read_text() == earlier
    (directory / name).unlink()
    ran = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem} --yes")
    assert ran.returncode == 2 and ran.stdout == "", ran.stderr
    assert ran.stderr.splitlines() == [*said, *forms_step("dfr-run", stem)]
    assert list(directory.glob("dfr-*.sh")) == [] and list(directory.glob("*.log")) == []
    for text in (fetched.stderr, ran.stderr):
        assert printed_problems(text) == [] and rendered_problems(text, here="admin shell") == [], text
    assert len(asked(tmp_path)) == 2


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("config", [None, REHEARSAL])
def test_dfr_run_runs_a_form_it_does_not_know(tmp_path: Path, shell_name: str, config: Optional[str]) -> None:
    """End to end, as a known form other than the teardown: dfr-run gets the script through
    dfr-fetch (a rehearsal's through its own), shows its line 2 and its values, says that it does
    not know what it creates and how to read the script before it answers the question (F5 of the
    review: no screen of dfr-run has a less line), asks Type yes, runs it into NAME.log, and ends
    with the script's status."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path, config)
    stem = _stem(config)
    name, log = f"dfr-{NEW_FORM}{stem}.sh", f"{NEW_FORM}{stem}.log"
    (tmp_path / "host-out").write_text(new_form_script())
    done = in_terminal(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem}", "yes\n")
    assert done.returncode == 0, done.stderr
    assert host_command(home) == f"{_remote(config)} setup {NEW_FORM} --packed"
    out = done.stdout.splitlines()
    title = out.index("# dsql-fallback-replicator 0.2.0: the replica of the existing database for")
    # Where it came from (folded: a rehearsal's name makes it 79 columns), then the script's line 2.
    assert out[0] == "" and " ".join(out[1:title]) == f"dfr-run: got {name} from {INSTANCE} ({REGION})"
    assert out[title + 1:title + 4] == ["# /etc/dsql-fallback-replicator/config.yaml", "",
                                        "the values it runs with (NAME=value in front of ./dfr-run changes one):"]
    assert shown_values(done.stdout) == [f"REGION={REGION}", "TARGET=app-db"]
    summary = setup_cmd.NEW_FORM_SUMMARY.replace("$script", name)
    assert summary == (f"this dfr-run does not know what it creates: to read it first, answer no, then less"
                       f" ~/dfr-setup/{name}")
    running = next(number for number, line in enumerate(out) if line.startswith("dfr-run: running "))
    assert out[title + 6:running - 1] == ["", *textwrap.wrap(summary, 76, break_long_words=False,
                                                             break_on_hyphens=False)]
    assert out[running - 1] == "" and " ".join(out[running:-2]) == f"dfr-run: running {name} (logged to ~/dfr-setup/{log})"
    assert out[-2:] == ["", f"RAN REGION={REGION} TARGET=app-db"]
    assert done.stderr == f"Type yes to run {name}: "
    assert logged(home / "dfr-setup" / log) == out[-1] + "\n"
    assert printed_problems(done.stdout) == [] and rendered_problems(done.stdout, here="admin shell") == []
    # Its exit status is the script's; its log is kept, after the first run's.
    (home / "dfr-setup" / name).write_text(new_form_script(status=3))
    failed = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem} --yes --local")
    assert failed.returncode == 3 and failed.stdout.splitlines()[-1] == f"RAN REGION={REGION} TARGET=app-db"
    ran = f"RAN REGION={REGION} TARGET=app-db\n"
    assert re.fullmatch(f"{LOG_STAMP}\n{ran}\n{LOG_STAMP}\n{ran}", (home / "dfr-setup" / log).read_text())


@pytest.mark.parametrize("shell_name", SHELLS)
def test_dfr_run_asks_for_a_form_it_does_not_know_as_for_any_other(tmp_path: Path, shell_name: str) -> None:
    """No terminal: the dry run with a value set by you and the confirmed command (exit 2), which
    pasted runs it with that value; anything but yes at dfr-run's question (not the teardown's own
    word): nothing ran, with the copy's run line."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    (tmp_path / "host-out").write_text(new_form_script())
    line = f"cd ~/dfr-setup && TARGET=app-db-2 ./dfr-run {NEW_FORM}"
    dry = shell_line(shell, tmp_path, home, line)
    assert dry.returncode == 2 and dry.stderr == "", dry.stderr
    assert "TARGET=app-db-2   (set by you)" in shown_values(dry.stdout)
    confirmed = f"cd ~/dfr-setup && TARGET=app-db-2 ./dfr-run {NEW_FORM} --yes"
    assert dry.stdout.splitlines()[-4:] == ["dry run: nothing ran", "", f"next: run dfr-{NEW_FORM}.sh, confirmed:",
                                            f"    {confirmed}"]
    assert rendered_problems(dry.stdout, here="admin shell") == [] and not (home / "dfr-setup" / "access.log").exists()
    pasted = shell_line(shell, tmp_path, home, confirmed)
    assert pasted.returncode == 0 and pasted.stdout.splitlines()[-1] == f"RAN REGION={REGION} TARGET=app-db-2"
    declined = in_terminal(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}", "no\n")
    assert declined.returncode == 0 and declined.stderr == f"Type yes to run dfr-{NEW_FORM}.sh: "
    assert declined.stdout.splitlines()[-3:] == ["nothing ran: yes was not typed",
                                                 f"to run this copy later (it is ~/dfr-setup/dfr-{NEW_FORM}.sh):",
                                                 f"    cd ~/dfr-setup && ./dfr-run {NEW_FORM} --local"]


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("copy", ["none", "whole", "cut"])
def test_dfr_run_of_a_form_the_host_does_not_have_runs_nothing_and_exits_2(tmp_path: Path, shell_name: str,
                                                                          copy: str) -> None:
    """The host refuses the form: dfr-fetch's screen with dfr-run's line (the host has no form, the
    clone's under next:), exit 2, whether or not a copy is here (none is offered since the
    2026-12-19 retest), which stays as it was; nothing logged, also with --yes."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    directory = home / "dfr-setup"
    name = f"dfr-{NEW_FORM}.sh"
    earlier = {"whole": new_form_script(), "cut": new_form_script()[:60], "none": None}[copy]
    if earlier is not None:
        (directory / name).write_text(earlier)
    refusal = no_such_form(NEW_FORM)
    (tmp_path / "host-err").write_text(refusal)
    for words in ("", " --yes"):
        done = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{words}")
        assert done.returncode == 2 and done.stdout == "", done.stderr
        assert done.stderr.splitlines() == [f"error: the host has no form {NEW_FORM}", "", *forms_step("dfr-run")]
        assert printed_problems(done.stderr) == [] and rendered_problems(done.stderr, here="admin shell") == []
        assert (directory / name).exists() == (earlier is not None)
        if earlier is not None:
            assert (directory / name).read_text() == earlier
        assert not (directory / f"{NEW_FORM}.log").exists()


@pytest.mark.parametrize("case", ["expired", "no answer", "incomplete"])
def test_dfr_run_gives_its_own_line_again_after_an_older_dfr_fetch_failed(tmp_path: Path, case: str) -> None:
    """A dfr-fetch older than its fail() screens (tools 5: a rehearsal's dfr-fetch-STEM, which only
    its own preparation rewrites) says no line that runs it again under dfr-run, which gave it: the
    new dfr-run gives it then, as before (the second review of the 2026-12-19 fixes: a failed fetch
    was a dead end). Under the old one's next: for expired credentials; with a next: of its own
    for no answer and a cut copy. Exit 1, nothing ran."""
    bash = shell_or_skip("bash")
    home = install(tmp_path)
    (home / "dfr-setup" / "dfr-fetch").write_text((TOOLS5 / "dfr-fetch").read_text().replace(
        "i-0123456789abcdef0", INSTANCE))
    arms = {"expired": [REFUSED], "no answer": _state("Pending"), "incomplete": []}[case]
    (tmp_path / "host-out").write_text(clone_from_host()[:500] if case == "incomplete" else "")
    done = shell_line(bash, tmp_path, home, run_command("clone").text, arms)
    assert done.returncode == 1 and done.stdout == "", done.stderr
    lines = done.stderr.splitlines()
    again = "    cd ~/dfr-setup && ./dfr-run clone"
    if case == "expired":
        assert lines[-2:] == ["next: renew this shell's AWS credentials, then run it again:", again], lines
    else:
        assert lines[-3:] == ["", "next: [admin shell] run it again:", again], lines
    assert not (tmp_path / "home" / "dfr-setup" / "clone.log").exists()


def test_a_failure_of_dfr_fetch_s_own_ends_dfr_run_alike_for_every_form(tmp_path: Path) -> None:
    """F3 of the generic forms' review: only dfr-fetch's exit 4 (the host has no such form, or what
    came is no script) makes dfr-run end with 2. A dfr-fetch printed off the host, which does not
    know its id (exit 2): its screen, with dfr-run's line, and exit 1 for a known form and one it
    does not know alike. A rehearsal's dfr-fetch still at tools 4, whose usage refuses a form it
    does not know (exit 2): exit 1 too, its usage alone (dfr-run adds nothing since the 2026-12-19
    retest). No AWS call."""
    bash = shell_or_skip("bash")
    home = install(tmp_path, instance=None)
    for form in ("clone", NEW_FORM):
        done = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {form}")
        assert done.returncode == 1 and done.stdout == "", done.stderr
        assert done.stderr.splitlines() == _fail_screen(NO_ID, NO_ID_STEP, f"I=<instance-id> ./dfr-run {form}")
    older = home / "dfr-setup" / "dfr-fetch-rehearsal"
    older.write_text((TOOLS4 / "dfr-fetch").read_text())
    older.chmod(0o755)
    done = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}-rehearsal")
    assert done.returncode == 1 and done.stdout == "", done.stderr
    lines = done.stderr.splitlines()
    assert lines[0] == "" and lines[1].startswith("usage: ./dfr-fetch FORM") and "nothing ran" not in lines, lines
    assert calls(tmp_path) == []


@pytest.mark.parametrize("shell_name", SHELLS)
@pytest.mark.parametrize("name", ["clone-rehersal", f"{NEW_FORM}-rehearsal"])
def test_dfr_run_says_so_when_the_name_s_dfr_fetch_is_not_here(tmp_path: Path, shell_name: str, name: str) -> None:
    """F6 of the generic forms' review: a NAME whose dfr-fetch-STEM is not here (a stem mistyped, or
    a rehearsal not prepared yet) is said so, its screen apart, not bash's error with a line
    number; exit 1 as before, no AWS call. With --local it is the copy that is not here."""
    shell = shell_or_skip(shell_name)
    home = install(tmp_path)
    stem = name[name.index("-"):]
    done = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {name}")
    assert done.returncode == 1 and done.stdout == "", done.stderr
    lines = done.stderr.splitlines()
    assert lines[0] == "" and " ".join(lines[1:]) == (
        f"nothing ran: ./dfr-fetch{stem} is not here (the preparation of its configuration writes it)")
    assert printed_problems(done.stderr) == [] and calls(tmp_path) == []
    local = shell_line(shell, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {name} --local")
    assert local.returncode == 1 and f"dfr-{name}.sh is not here: nothing ran" in local.stderr


@pytest.mark.parametrize("config", [None, LONG, LONGER])
def test_the_screens_of_a_form_it_does_not_know_paste(tmp_path: Path, config: Optional[str]) -> None:
    """Every line within 76 columns, a rehearsal's long names included (H15), none whose wrap
    changes what it runs: dfr-fetch's and dfr-run's screens of a form they do not know, when it
    comes whole, when the host has no such form (the host's error not shown), when what came is no
    script, and when the copy or the stem's dfr-fetch is not here."""
    bash = shell_or_skip("bash")
    home = install(tmp_path, config)
    stem = _stem(config)
    refusal = no_such_form(NEW_FORM, config or SERVICE_CONFIG)
    texts: list[tuple[str, list[str]]] = []
    for host_out, host_err in ((new_form_script(), ""), ("", refusal), (NOT_A_SCRIPT, "")):
        (tmp_path / "host-out").write_text(host_out)
        (tmp_path / "host-err").write_text(host_err)
        # No copy here when the host refuses: dfr-run names the forms it knows (a whole one it offers).
        (home / "dfr-setup" / f"dfr-{NEW_FORM}{stem}.sh").unlink(missing_ok=True)
        for line in (f"./dfr-fetch{stem} {NEW_FORM}", f"./dfr-run {NEW_FORM}{stem}"):
            done = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && {line}")
            # The host's error is not shown (the 2026-12-19 retest): its host command neither.
            assert rendered_problems(done.stderr, here="admin shell") == [], done.stderr
            texts += [(done.stdout, []), (done.stderr, [])]
    (tmp_path / "host-out").write_text(new_form_script())
    (tmp_path / "host-err").write_text("")
    shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-fetch{stem} {NEW_FORM}")
    (home / "dfr-setup" / f"dfr-{NEW_FORM}{stem}.sh").unlink()
    missing = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem} --local")
    assert missing.returncode == 1 and _joined(missing.stderr.splitlines()) == [
        f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}{stem}"]
    elsewhere = shell_line(bash, tmp_path, home, f"cd ~/dfr-setup && ./dfr-run {NEW_FORM}-{'x' * 40}")
    assert elsewhere.returncode == 1 and "is not here (the preparation" in " ".join(elsewhere.stderr.split())
    texts += [(missing.stderr, []), (elsewhere.stderr, [])]
    joined = "".join(text for text, _ in texts)
    assert [said for said in ("has no form", "does not know what it creates", "is no admin shell script",
                              "run it as prepare, clone") if said not in joined] == [], joined
    for text, _ in texts:
        assert printed_problems(text) == [] and wrap_problems(text) == [], text
        assert rendered_problems(text, here="admin shell") == [], text
