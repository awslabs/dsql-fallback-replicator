# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin shell's bash reads with whole words (STYLE rule 45; batch E, B4, rule 5's step 8): a
person who reads a script with ``less`` before running it (the guides' advice, F6) reads
``${text/"$1"/…}``, not the one-letter locals of rule 13 (V7, the 2026-12-08 compaction to fit
23,400 plain bytes, which the packed transport made needless). A rename only: every screen,
``NAME.log``, exit code and AWS call as before, and the protocol between the pieces keeps its names
(DFR_TTY, DFR_COLOR, VERBOSE, TEARDOWN, CUTOVER_AT, RESTORE_TIME, the values, NEXT, KEEP, …).

- No function of a script has a one-letter variable: none declared ``local``, looped (``for x``)
  or read (``read … x``); ``_`` counts a loop. A function's own variable is a lowercase word
  declared ``local``, so a person's exported variable of that name never reaches it (``local x``
  with no value is unset, bash 3.2 too). The forms' top-level names from before section 6.8 of
  the packed design (S, P, G, I, i, a, …) are a change of their own, and stay.
- The renamed globals are gone where they were renamed (``RENAMED``), and each new name is
  there: the map is alive.
- No new global is a value of a form, a name of the protocol, or one bash, the AWS CLI or a
  program the scripts call reads.
- None is read from the environment: each is assigned before it is read on every path, so a run
  with all of them exported is the same run.
- Since batch E's review: what a script sets for ``end`` and ``live`` only where it needs one
  (NEXT, KEEP, AGAIN, OTHER_WAY, was OR, VERDICT, STOPPED, LIVE) is emptied in the helpers' first
  lines, so that one exported in the person's shell never changes a verdict or its run line
  (E-PRE-1: ``AGAIN='teardown --yes'`` made a failed clone's run line skip the teardown's typed
  word); and no form takes a name the helpers keep for themselves (the stream's live CDC stream
  was ``LIVE``, which ``live`` empties on a terminal: a second stream was created).

The preparation's dfr-fetch and dfr-run (its ``DFR_SCRIPT`` heredocs) are the tools': their names
are checked with the tools, on their code (``_code``: comments and quoted literal text blanked),
for the service's file, a rehearsal's and off the host:

- No variable of the tools has one letter but the overrides I and R, and the renamed names
  (test_fetch_scripts.TOOLS_RENAMED) are gone, each new one there.
- dfr-run assigns no uppercase variable but BLOCK and what it hands on (``RUN_SETS``), so its
  ``${!key-}`` reads a value's name only.
- No new name is a value, a protocol name (case-sensitively: dfr-fetch's ``next`` is no
  ``NEXT``) or one the shell, the AWS CLI or a program the tools call reads.
- None is read from the environment: 16 of test_fetch_scripts' tools 5 cases
  (``TOOLS_PROBED_CASES``), run again with every new name exported, are the same runs."""

from __future__ import annotations

import functools
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Sequence

import pytest

from dsql_fallback_replicator.cli import setup_cmd, setup_forms
from dsql_fallback_replicator.config.model import AccessRecord

from . import test_existing_access as access
from . import test_teardown_existing as existing_teardown
from .setup_harness import INSTANCE, PREPARE, SERVICE_CONFIG, clone_config, refused, run_script
from .test_setup_forms import ACCOUNT, CREATED as STREAM_CREATED, into, listed, record, stdin_of, tag_and_time
from .test_setup_scripts import LONG_ROLE, MATRIX, RDS_HOST, _large, _scripts

# The scripts' names made readable in batch E (STYLE rule 45), by the forms whose bash has them:
# old -> new (CT was two things in the teardown: the CDC streams' loop and the clone's time).
RENAMED: dict[str, dict[str, tuple[str, ...]]] = {
    "every": {"AT": ("WHERE",), "Z": ("ESC",), "B": ("BLANK",), "STEP_AT": ("STEP_START",),
              "OR": ("OTHER_WAY",)},
    "prepare": {"D": ("TOOLS_DIR",)},
    "clone": {"E": ("CREATED_EPOCH",)},
    "clone rds": {"L": ("LATEST_EPOCH",)},
    "teardown": {"DONE_S": ("DONE_EPOCH",), "MAY": ("UNDATED",), "OC": ("TIME_AND_TAG",),
                 "CT": ("CLONE_CREATED", "CREATED"), "OF": ("FALLBACK_OF",), "KT": ("KINESIS_CREATED",),
                 "W": ("TIME_NOTE",), "K": ("DATED",), "A": ("REASON",), "U": ("USES",),
                 # SAID went with the 2026-12-18 end (G11: the typed answer is ask_word's ANSWER).
                 "t": ()},
}
# The helpers' and the forms' functions' own variables since batch E (each declared local); the
# 2026-12-18 end (G04) has no before (wait_for's WHERE) and no fail (end's old verdict) any more.
LOCALS = ("parts", "left", "unit", "size", "code", "line", "pad", "more", "word", "filled", "words", "text",
          "label", "took", "color", "count", "name", "minutes", "wanted", "raw", "state", "tries", "began",
          "said", "temp", "shown", "policy", "digits", "whole")
# What the pieces pass each other (the tools to a script, a block to the tools, a person before
# ./dfr-run), and the helpers' globals a script sets for end and live (EMPTIED): never a new name.
PROTOCOL = ("DFR_TTY", "DFR_COLOR", "DFR_RUN", "DFR_TOOLS_ONLY", "VERBOSE", "NO_COLOR", "TERM", "TEARDOWN",
            "CUTOVER_AT", "RESTORE_TIME", "AWS_DEFAULT_OUTPUT", "LC_ALL", "I", "R", "NEXT", "KEEP", "AGAIN",
            "VERDICT", "STOPPED", "LIVE", "WAITER", "NEWER")
# What bash, the AWS CLI and the programs the scripts call (date, sed, awk, grep, tr, fold, gzip,
# less) read or set; the prefixes and suffixes below too, each in either case.
READ_BY_OTHERS = ("PATH", "HOME", "PWD", "OLDPWD", "LANG", "LANGUAGE", "TZ", "TZDIR", "TERM", "IFS", "PS1", "PS2",
                  "PS3", "PS4", "SECONDS", "RANDOM", "GROUPS", "REPLY", "LINES", "COLUMNS", "OPTARG", "OPTIND",
                  "OPTERR", "TMPDIR", "EPOCHSECONDS", "EPOCHREALTIME", "SHELLOPTS", "HISTFILE", "HISTSIZE", "PAGER",
                  "EDITOR", "VISUAL", "GZIP", "POSIXLY_CORRECT", "UID", "EUID", "PPID", "HOSTNAME", "HOSTTYPE",
                  "OSTYPE", "MACHTYPE", "SHLVL", "FUNCNAME", "PIPESTATUS", "LINENO", "CDPATH", "ENV", "MAIL",
                  "MAILPATH", "PROMPT_COMMAND", "TIMEFORMAT", "GLOBIGNORE", "FIGNORE", "INPUTRC", "TMOUT", "SHELL",
                  "USER", "LOGNAME", "NLSPATH", "AWKPATH", "GREP_OPTIONS", "GREP_COLOR", "GREP_COLORS",
                  "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY")
READ_BY_PREFIX = ("AWS_", "LC_", "BASH", "LESS", "HIST", "COMP_")
READ_BY_SUFFIX = ("_PROXY",)
DFR_SCRIPT = re.compile(r"<<'(\w+)'\n.*?\n\1\n", re.S)
FUNCTION = re.compile(r"^(\s*)([A-Za-z_]\w*)\(\) \{")
IDENT = re.compile(r"[A-Za-z_]\w*")


def _existing_forms() -> dict[str, str]:
    """Batch F's forms (F-11 of its review): the access script of a database that exists now, a
    cluster's and an instance's, MySQL's and PostgreSQL's, the first run's and with a recorded
    rule; and the teardown in existing mode, MySQL's and PostgreSQL's. Their heredocs cut out."""
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=access.NEW_RULE,
                          ingress_group=access.DB_GROUP, source_group=access.HOST_GROUP, port=3306)
    scripts = {
        "access|aurora-mysql|aurora|cluster": access._script(),
        "access|aurora-mysql|rds|instance": access._script(access._config(host=access.DB_INSTANCE, platform="rds")),
        "access|aurora-postgresql|aurora|cluster": access._script(access._config("aurora-postgresql")),
        "access|aurora-mysql|aurora|recorded": access._script(record=record),
        "teardown-existing|aurora-mysql|aurora|cluster": existing_teardown.script(),
        "teardown-existing|aurora-postgresql|aurora|cluster": existing_teardown.script(
            existing_teardown.existing_config("aurora-postgresql"), port=5432, access_port=5432),
    }
    return {key: DFR_SCRIPT.sub("<<'\\1'\n\\1\n", script) for key, script in scripts.items()}


def _forms() -> dict[str, str]:
    """Every form for each configuration of the budgets' matrix with the service's file: the
    preparation (its heredocs cut out: the tools and the policies are no bash of its own), the
    clone, the stream, and the teardown in each canary state and before the clone; and batch F's
    (``_existing_forms``)."""
    scripts = {}
    for engine, platform, variant in MATRIX:
        cfg = _large(engine, platform, variant)
        for form, script in _scripts(cfg, SERVICE_CONFIG, LONG_ROLE, ["sg-0aaa1111bbbb2222c"]).items():
            scripts[f"{form}|{engine}|{platform}|{variant}"] = DFR_SCRIPT.sub("<<'\\1'\n\\1\n", script)
    return {**scripts, **_existing_forms()}


FORMS = _forms()


def _kinds(key: str) -> list[str]:
    """The RENAMED entries of a form: every one's, its own, an RDS clone's."""
    form, _, platform, _ = key.split("|")
    kind = form.split()[0]
    kinds = ["every", kind, *(["clone rds"] if kind == "clone" and platform == "rds" else [])]
    return [kind for kind in kinds if kind in RENAMED]


def _functions(script: str) -> list[tuple[str, str]]:
    """Each function a script defines (but main, the whole body: _wrapped) with its text: its first
    line and every line indented more after it, then its closing ``}`` at its own indent."""
    lines = script.split("\n")
    found = []
    for at, line in enumerate(lines):
        start = FUNCTION.match(line)
        if start is None or start.group(2) == "main":
            continue
        indent, body = len(start.group(1)), [line]
        for after in lines[at + 1:]:
            depth = len(after) - len(after.lstrip())
            if after.strip() and depth > indent:
                body.append(after)
                continue
            if after.strip().startswith("}") and depth == indent:
                body.append(after)
            break
        found.append((start.group(2), "\n".join(body)))
    return found


def _word_end(text: str, at: int) -> int:
    """Where the shell word that starts at ``at`` (a value after ``name=``) ends: quotes, ``$(…)``,
    ``${…}`` and ``(…)`` taken whole."""
    depth = 0
    while at < len(text):
        char = text[at]
        if char == "\\":
            at += 2
            continue
        if char == "'":
            at = text.index("'", at + 1) + 1
            continue
        if char == '"':
            at += 1
            while text[at] != '"':
                at += 2 if text[at] == "\\" else 1
            at += 1
            continue
        if char in "({":
            depth += 1
        elif char in ")}":
            if depth == 0:
                return at
            depth -= 1
        elif depth == 0 and char in " \t\n;|&":
            return at
        at += 1
    return at


def _declared(body: str) -> list[str]:
    """The names a function declares ``local``."""
    names = []
    for found in re.finditer(r"(?<![\w-])local[ \t]", body):
        at = found.end()
        while (name := re.compile(r"[ \t]*([A-Za-z_]\w*)").match(body, at)) is not None:
            names.append(name.group(1))
            at = name.end()
            if at < len(body) and body[at] == "=":
                at = _word_end(body, at + 1)
            if at >= len(body) or body[at] not in " \t":
                break
    return names


def _looped(body: str) -> list[str]:
    return re.findall(r"(?<![\w-])for[ \t]+([A-Za-z_]\w*)", body)


def _read(body: str) -> list[str]:
    """The names ``read`` sets (its options and ``-a``'s array too: an option is no name)."""
    return [name for found in re.finditer(r"(?<![\w-])read((?:[ \t]+-[A-Za-z]+)*)((?:[ \t]+[A-Za-z_]\w*)+)", body)
            for name in found.group(2).split()]


def _values(script: str) -> set[str]:
    """dfr-run's values: the names from REGION= to the first if or exec (its awk)."""
    view = re.search(r"^REGION=.*?^(?:if|exec) ", script, re.S | re.M)
    assert view is not None
    return set(re.findall(r"^([A-Z0-9_]+)=", view.group(0), re.M))


@pytest.mark.parametrize("key", sorted(FORMS))
def test_no_function_of_a_script_has_a_one_letter_variable(key: str) -> None:
    functions = _functions(FORMS[key])
    assert {"say", "step", "wrap", "wait_until", "end"} <= {name for name, _ in functions}, key
    for name, body in functions:
        short = [variable for variable in (*_declared(body), *_looped(body), *_read(body))
                 if len(variable) == 1 and variable != "_"]
        assert short == [], (key, name, short)


def test_the_function_parser_finds_what_a_function_declares() -> None:
    """The parser itself, on the shapes the scripts use: a value with spaces in quotes or in
    $((…)), an array, an empty one, several on a line, a one-line function and a closing ``}``."""
    script = "\n".join([
        'one() { local text="-- to here " count=$((SECONDS - 1)) words=() label=; for word; do :; done; }',
        "two() {",
        "  local name=$1 out err; shift",
        "  while IFS= read -r line; do :; done; read -r -a parts <<<\"$1\"",
        "}",
        "three() { local temp=$TOOLS_DIR/.$1.new; cat >\"$temp\"; }"])
    functions = dict(_functions(script))
    assert set(functions) == {"one", "two", "three"} and functions["two"].endswith("\n}")
    assert _declared(functions["one"]) == ["text", "count", "words", "label"] and _looped(functions["one"]) == ["word"]
    assert _declared(functions["two"]) == ["name", "out", "err"] and _read(functions["two"]) == ["line", "parts"]
    assert _declared(functions["three"]) == ["temp"]


def _uses(script: str, name: str) -> list[str]:
    """Where ``name`` is a variable of ``script``: expanded ($X, ${X…}), assigned (X=, X+=), read
    (read … X), got (get X …) or an arithmetic word ((… X …))."""
    patterns = [rf"(?<![\w$])\${name}(?!\w)", rf"\$\{{[#!]?{name}(?!\w)", rf"(?<![\w$#!.:/-]){name}\+?=",
                rf"(?<![\w-])get {name} "]
    uses = [found.group(0) for pattern in patterns for found in re.finditer(pattern, script)]
    uses += [f"read … {name}" for _ in range(_read(script).count(name))]
    for inside in re.findall(r"\(\((.*?)\)\)", script):
        uses += [f"(( {inside} ))" for found in re.finditer(rf"(?<![\w$#{{]){name}(?!\w)", inside)]
    return uses


@pytest.mark.parametrize("key", sorted(FORMS))
def test_the_renamed_names_are_gone_from_the_scripts(key: str) -> None:
    script = FORMS[key]
    for kind in _kinds(key):
        for old, new in RENAMED[kind].items():
            assert _uses(script, old) == [], (key, old)
            assert all(_uses(script, name) for name in new), (key, new)


def _protected(name: str) -> bool:
    """A protocol name exactly (bash's names are case-sensitive: dfr-fetch's local next is no NEXT);
    one the shell or another program reads in either case (http_proxy is read as HTTP_PROXY is)."""
    upper = name.upper()
    return (upper in READ_BY_OTHERS or name in PROTOCOL or upper.startswith(READ_BY_PREFIX)
            or upper.endswith(READ_BY_SUFFIX))


def test_no_new_name_is_a_value_a_protocol_name_or_the_shell_s() -> None:
    globals_ = {name for kind in RENAMED.values() for new in kind.values() for name in new}
    values = set().union(*(_values(script) for script in FORMS.values()))
    assert {"REGION", "DSQL_CLUSTER", "DONE_AT", "KINESIS_ARN", "CLONE", "ORIGINAL", "DELETE_CLONE"} <= values
    assert globals_ & values == set() and globals_ & set(PROTOCOL) == set()
    assert [name for name in (*globals_, *LOCALS) if _protected(name)] == []
    # Each local is declared where it is used (no function reads one it did not declare).
    declared = {name for script in FORMS.values() for _, body in _functions(script) for name in _declared(body)}
    assert set(LOCALS) <= declared, set(LOCALS) - declared
    # Uppercase globals, lowercase locals (the scripts' convention).
    assert all(name.isupper() for name in globals_) and all(name.islower() for name in LOCALS)


def _assigned_upper(scripts: Sequence[str]) -> set[str]:
    return {name for script in scripts for name in _assigned(_code(script)) if name.isupper()}


@functools.cache
def _existing_names() -> tuple[frozenset[str], frozenset[str]]:
    """Batch F's new names (F-11 of its review): the globals its forms assign that no clone-mode
    form does, but their values (the access script's INGRESS_GROUP, SHARED_GROUP and MASTER_SECRET
    are values a person gives on the run line), and the locals its forms' functions declare."""
    existing = _existing_forms()
    others = [script for key, script in FORMS.items() if key not in existing]
    values = set().union(*(_values(script) for script in existing.values()))
    globals_ = _assigned_upper(list(existing.values())) - _assigned_upper(others) - values
    declared = {name for script in existing.values() for _, body in _functions(script) for name in _declared(body)}
    before = {name for script in others for _, body in _functions(script) for name in _declared(body)}
    return frozenset(globals_), frozenset(declared - before)


def test_batch_f_s_forms_keep_none_of_the_old_names() -> None:
    """The access script and the existing-mode teardown are new: no name batch E renamed, of any
    form, came back in them."""
    for key in _existing_forms():
        for kind in RENAMED.values():
            for old in kind:
                assert _uses(FORMS[key], old) == [], (key, old)


def test_batch_f_s_new_names_are_no_value_protocol_name_or_the_shell_s() -> None:
    EXISTING_GLOBALS, EXISTING_LOCALS = _existing_names()
    values = set().union(*(_values(script) for script in FORMS.values()))
    assert {"RECORDED_RULE", "GROUP_NAMED", "ONLY_GROUPS", "RULES_LEFT", "REVOKED"} <= EXISTING_GLOBALS
    assert {"INGRESS_GROUP", "SHARED_GROUP", "MASTER_SECRET", "ACCESS_RULE"} <= values
    assert EXISTING_GLOBALS & values == set() and EXISTING_GLOBALS & set(PROTOCOL) == set()
    assert [name for name in (*EXISTING_GLOBALS, *EXISTING_LOCALS) if _protected(name)] == []
    assert all(name.islower() and len(name) > 1 for name in EXISTING_LOCALS), EXISTING_LOCALS


# --------------------------------------------------------------------------- what end and live read


# What a script sets for end (the verdict and its run line) and live, only where it needs one:
# emptied in the helpers' first lines since batch E's review (E-PRE-1, E-UX-7), each exported here
# with a value that shows if it leaks in: AGAIN='teardown --yes' made a failed clone's run line
# skip the teardown's typed word, KEEP put a command before ./dfr-run, VERDICT=1 hid the verdict
# and its run line, STOPPED=1 said Ctrl-C.
# The 2026-12-18 end's own (G04): LEAD, end's line 1 a script chose; CAUSE, why a step stopped;
# KIND, DONE_KINDS and STEP_KINDS, the rows done and to do; LIVE_TEXT, the step's live line;
# GOES_ON and GOING, what AWS goes on doing; WAITING, a stop that is a wait; ASKING=1, nothing
# can have changed (a Ctrl-C at the question is a cancel); DONE and TODO, a script's own done and
# to do rows (the teardown's, G11-07); MILESTONE, a line kept above the stop (G05); LOOK, the stop's
# ! row a script chose (the teardown's clone without its protection, G11-07); ABOUT, the live line's
# estimate; STEPS, STEPS_DONE and DONE_BEFORE, the live line's count (decision A of the 2026-12-20
# retest: n, k, and the kinds a stopped preparation did).
EMPTIED = {"NEXT": "x-dfr-probe next", "KEEP": "echo INJECTED;", "AGAIN": "teardown --yes",
           "OTHER_WAY": "x-dfr-probe other way", "VERDICT": "1", "STOPPED": "1", "LIVE": "1",
           "LEAD": "x-dfr-probe lead", "CAUSE": "x-dfr-probe cause", "KIND": "x-dfr-probe kind",
           "LIVE_TEXT": "x-dfr-probe live", "GOES_ON": "x-dfr-probe goes on", "GOING": "x-dfr-probe going",
           "WAITING": "1", "DONE_KINDS": "x-dfr-probe done", "STEP_KINDS": "x-dfr-probe kinds", "ASKING": "1",
           "DONE": "x-dfr-probe done row", "TODO": "x-dfr-probe to do", "MILESTONE": "1",
           "LOOK": "x-dfr-probe look", "ABOUT": "7", "STEPS": "9", "STEPS_DONE": "4",
           "DONE_BEFORE": "x-dfr-probe before"}
EMPTYING = ("NEXT='' KEEP=() AGAIN='' OTHER_WAY='' VERDICT='' STOPPED='' LEAD='' CAUSE='' KIND='' LIVE_TEXT=''"
            " GOES_ON='' GOING='' WAITING='' DONE_KINDS='' STEP_KINDS='' ASKING='' DONE='' TODO='' MILESTONE=''"
            " LOOK='' ABOUT=0 STEPS=0 STEPS_DONE=0 DONE_BEFORE='' RUN_START=$SECONDS LIVE=")


@pytest.mark.parametrize("key", sorted(FORMS))
def test_the_helpers_empty_what_end_and_live_read_before_anything_runs(key: str) -> None:
    """The line is the helpers' third, after SCREEN's and DFR_TTY's and before any function (main,
    the whole body, aside), trap or step: before it only the values are set."""
    script = FORMS[key]
    assert script.count(EMPTYING) == 1 and set(EMPTIED) <= set(IDENT.findall(EMPTYING))
    lines = script.split("\n")
    at = lines.index(EMPTYING)
    assert lines[at - 1].startswith("DFR_TTY=1; ") and lines[at - 2].startswith("SCREEN=; "), key
    assert lines[at - 3] == "exec 3>&2", key
    before = [line for line in lines[:at] if line != "main() {"]
    assert not any(FUNCTION.match(line) or line.startswith("trap ") for line in before), key


def _failing() -> dict[str, tuple[str, str]]:
    """Each form as the service's file prints it, typical values: (the form ./dfr-run runs, its
    script); batch F's access script and existing-mode teardown too (F-11)."""
    return {"prepare": ("prepare", setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                        instance_id=INSTANCE)),
            "clone": ("clone", setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                      instance_id=INSTANCE, host_groups=["sg-0aaa1111bbbb2222c"])),
            "stream": ("stream", setup_forms.render_stream(clone_config(), SERVICE_CONFIG, role="dfr-host",
                                                           instance_id=INSTANCE)),
            "teardown": ("teardown", setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())),
            "access": ("access", access._script()),
            "teardown in existing mode": ("teardown", existing_teardown.script())}


FAILING = _failing()


@pytest.mark.parametrize("label", sorted(FAILING))
def test_a_failure_s_verdict_and_run_line_ignore_what_the_person_s_shell_exported(tmp_path: Path, label: str) -> None:
    """Every AWS call refused: the run stops at its first, with next:, the run line to paste and
    the verdict. With each of EMPTIED exported in turn the same exit, screens and calls, and the
    run line still the script's own (never ``./dfr-run teardown --yes``, nothing before
    ./dfr-run); before the review VERDICT=1 printed no verdict at all."""
    form, script = FAILING[label]
    every = (f"*) {refused()};;",)
    plain = run_script(script, tmp_path / "plain", every, defaults=(), name=f"dfr-{form}.sh")
    assert plain.code != 0 and f"    cd ~/dfr-setup && ./dfr-run {form}\n" in plain.err, plain.err
    # The 2026-12-18 end: line 1 says where it stopped, then next: with the run line (G04); a
    # script that checks the shell's account first cannot tell, refused there (no rows).
    sections = plain.err.rstrip("\n").split("\n\n")
    assert sections[-1].startswith("next: [admin shell] "), plain.err
    assert re.match(r"(stopped (before|at) [^:\n]+: AWS refused a call|cannot tell: AWS refused the account check)"
                    r" \(AccessDenied\)", sections[-2]), plain.err
    # And WHAT, which get names when AWS fails, in batch F's forms: the existing-mode teardown said
    # "could not ask AWS about" a person's exported WHAT (F-11). The clone-mode teardown's helper
    # reads it too; that form stays byte for byte (test_clone_mode_unchanged.py).
    what = {"WHAT": "x-dfr-probe what"} if label in ("access", "teardown in existing mode") else {}
    for name, value in {**EMPTIED, **what}.items():
        ran = run_script(script, tmp_path / name, every, defaults=(), name=f"dfr-{form}.sh", env={name: value})
        assert (ran.code, ran.out, ran.err, ran.calls) == (plain.code, plain.out, plain.err, plain.calls), name


# What the helpers set for their own bookkeeping, and the shapes they set it in: live's LIVE (a
# live line shows; the INT traps' LIVE=1 before live "" takes the ^C away), the escape's start,
# the step's start. A form that took one for something of its own lost it on a terminal: the
# stream's live CDC stream was LIVE, which say's live "" emptied (batch E's review).
HELPERS_OWN = {"LIVE": ("LIVE=$1;", 'LIVE=1 live ""', "LIVE=\n"), "ESC": ("ESC=${DFR_COLOR:+",),
               "STEP_START": ("STEP_START=$SECONDS",)}


@pytest.mark.parametrize("key", sorted(FORMS))
def test_no_form_takes_a_name_the_helpers_keep_for_themselves(key: str) -> None:
    script = FORMS[key]
    for name, shapes in HELPERS_OWN.items():
        for found in re.finditer(rf"(?<![\w$#!.:/-]){name}=", script):
            assert script.startswith(shapes, found.start()), (key, script[found.start():found.start() + 40])
        assert name not in (*_declared(script), *_looped(script), *_read(script)), (key, name)


# --------------------------------------------------------------------------- nothing read from the environment


PROBE = "x-dfr-probe"
_NOW = datetime.now(timezone.utc).replace(microsecond=0)


def _iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _probed() -> dict[str, str]:
    """Every new name, global and local, exported."""
    names = {name for kind in RENAMED.values() for new in kind.values() for name in new} | set(LOCALS)
    return {name: PROBE for name in names}


# Each case: (name, script, aws answers first, the run's environment, typed). The times are derived
# from one moment taken once (both runs alike) or are the harness's fixed ones against the record's
# fixed DONE_AT, never a fixed date against the clock.
CUTOVER = _iso(_NOW - timedelta(hours=1))


def _cases() -> list[tuple[str, str, Sequence[str], dict[str, str], Optional[str]]]:
    clone = setup_cmd.render_clone(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE,
                                   host_groups=["sg-0aaa1111bbbb2222c"])
    rds = setup_cmd.render_clone(clone_config(platform="rds", host=RDS_HOST), SERVICE_CONFIG, role="dfr-host",
                                 instance_id=INSTANCE, host_groups=["sg-0aaa1111bbbb2222c"])
    stream = setup_forms.render_stream(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    prepare = setup_cmd.render_cli(clone_config(), SERVICE_CONFIG, role="dfr-host", instance_id=INSTANCE)
    teardown = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record())
    deleting = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(delete_clone=True))
    after = (record().host_done_at + timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%S.000000+00:00")
    restore = _iso(_NOW - timedelta(minutes=30))
    there = ("*DBClusterIdentifier*) echo app-fallback;;", f"*ClusterCreateTime*) echo {CUTOVER};;")
    return [
        ("the clone", clone, (), {"CUTOVER_AT": CUTOVER}, None),
        # No pin, the clone there: 15 minutes before its creation (CREATED_EPOCH).
        ("the clone there already", clone, there, {}, None),
        # RESTORE_TIME before LatestRestorableTime (LATEST_EPOCH), then the restore.
        ("the RDS clone", rds, (f"*LatestRestorableTime*) echo {_iso(_NOW - timedelta(minutes=10))};;",
                                f"*Endpoint*) echo {RDS_HOST};;"),
         {"RESTORE_TIME": restore, "CUTOVER_AT": CUTOVER}, None),
        ("the RDS clone too late", rds, (f"*LatestRestorableTime*) echo {_iso(_NOW - timedelta(hours=1))};;",),
         {"RESTORE_TIME": restore, "CUTOVER_AT": CUTOVER}, None),
        ("a failing step", clone, (f"*describe-instance-information*) {refused()};;",), {}, None),
        # A FAILED one deleted (DELETE_FAILED=yes), a new one created and waited for.
        ("the stream", stream, (listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")), into("old1"),
                                *STREAM_CREATED), {"DELETE_FAILED": "yes"}, None),
        ("the preparation", prepare, PREPARE, {}, None),
        ("the teardown without a terminal", teardown, ACCOUNT, {}, None),
        ("the teardown, not typed", teardown, ACCOUNT, {"DFR_COLOR": "1"}, "no\n"),
        ("the teardown, a clone made after the host part", teardown, (tag_and_time(at=after), *ACCOUNT),
         {"TEARDOWN": "yes"}, None),
        ("the teardown, a clone of no time it can read", teardown, (tag_and_time(at="None"), *ACCOUNT),
         {"TEARDOWN": "yes"}, None),
        ("the teardown that deletes the clone", deleting, ACCOUNT, {"TEARDOWN": "yes"}, None),
    ]


CASES = _cases()


@pytest.mark.parametrize("case", range(len(CASES)), ids=[case[0] for case in CASES])
def test_the_scripts_read_no_new_name_from_the_environment(tmp_path: Path, case: int) -> None:
    """Each run twice, once as it is and once with every new name exported (as a person's shell
    might have one): the same exit, screen, error output and AWS calls (the final snapshot's day,
    the shell's date, alike should the two runs straddle midnight)."""
    _, script, answers, env, typed = CASES[case]
    runs = []
    for which, extra in (("plain", {}), ("probed", _probed())):
        with stdin_of(typed):
            ran = run_script(script, tmp_path / which, answers, env={**extra, **env})
        runs.append(tuple(re.sub(r"-dfr-final-\d{8}\b", "-dfr-final-DAY", str(part))
                          for part in (ran.code, ran.out, ran.err, ran.calls)))
    assert runs[0] == runs[1]
    assert PROBE not in runs[1][1] + runs[1][2] + runs[1][3]


def _existing_cases() -> list[tuple[str, str, Sequence[str], dict[str, str], Optional[str], bool]]:
    """Batch F's runs (F-11): (name, script, aws answers first, the run's environment, typed, the
    harness's default answers after them). The access script as its tests run it (no default
    answers): the first run, a group named, a recorded rule kept and one replaced, an instance of a
    cluster, the master user's secret, a shared group, the host offline; the existing-mode
    teardown's plan, a typed no, its run and a rule of another source kept."""
    a, t = access, existing_teardown
    record = AccessRecord(database="reporting-db", reached=True, ingress_rule=a.NEW_RULE, ingress_group=a.DB_GROUP,
                          source_group=a.HOST_GROUP, port=3306)
    replaced = AccessRecord(database="reporting-db", reached=True, ingress_rule=a.OLD_RULE, ingress_group=a.DB_GROUP,
                            source_group=a.OLD_SOURCE, port=3306)
    master = a._config(credentials={"secret_arn": a.MASTER})
    shared = a.account(groups=(a.DB_GROUP, a.SHARED_GROUP),
                       nics={a.SHARED_GROUP: "interface\\ti-0999888877776666a\\t123\\tx\\n"})
    instance = a._script(a._config(host=a.DB_INSTANCE, platform="rds"))
    teardown = t.script()
    answers = [t.rule_is(t.facts()), *t.EXISTING_ACCOUNT]
    kept = [t.rule_is(t.facts(source="sg-0eee0000eeee0000e")), *t.EXISTING_ACCOUNT]
    return [
        ("the access, first run", a._script(), a.account(), {}, None, False),
        ("the access, a group named", a._script(), a.account(), {"INGRESS_GROUP": a.DB_GROUP}, None, False),
        ("the access, its recorded rule", a._script(record=record),
         a.account(recorded=f"printf '{a._rule()}\\n'", reach="reachable"), {}, None, False),
        ("the access, a recorded rule replaced", a._script(record=replaced),
         a.account(recorded=f"printf '{a._rule(source=a.OLD_SOURCE)}\\n'"), {"INGRESS_GROUP": a.DB_GROUP}, None,
         False),
        ("the access, an instance of a cluster", instance,
         a.account(facts=a._facts(endpoint=a.DB_INSTANCE, part_of="reporting-db-cluster")), {}, None, False),
        ("the access, the master user's secret", a._script(master),
         a.account(facts=a._facts(master=a.MASTER), secrets={a.MASTER: "rds!cluster-1111\\tNone"}), {}, None, False),
        ("the access, a shared group", a._script(), shared, {"INGRESS_GROUP": a.SHARED_GROUP}, None, False),
        ("the access, the host offline", a._script(), a.account(online=False), {}, None, False),
        ("the existing teardown's plan", teardown, answers, {}, None, True),
        ("the existing teardown, not typed", teardown, answers, {"DFR_COLOR": "1"}, "no\n", True),
        ("the existing teardown", teardown, answers, {"TEARDOWN": "yes"}, None, True),
        ("the existing teardown, a rule kept", teardown, kept, {"TEARDOWN": "yes"}, None, True),
    ]


EXISTING_CASES = _existing_cases()


@pytest.mark.parametrize("case", range(len(EXISTING_CASES)), ids=[case[0] for case in EXISTING_CASES])
def test_batch_f_s_scripts_read_no_name_of_theirs_from_the_environment(tmp_path: Path, case: int) -> None:
    """As above, with batch F's new globals and locals exported too, and WHAT, which get names
    when AWS fails (the existing-mode teardown read one a person's shell exported before F-11)."""
    _, script, answers, env, typed, defaults = EXISTING_CASES[case]
    probe = {**_probed(), **{name: PROBE for name in (*_existing_names()[0], *_existing_names()[1], "WHAT")}}
    runs = []
    for which, extra in (("plain", {}), ("probed", probe)):
        with stdin_of(typed):
            ran = run_script(script, tmp_path / which, answers, env={**extra, "NO_COLOR": "1", **env},
                             **({} if defaults else {"defaults": ()}))
        runs.append((ran.code, ran.out, ran.err, "\n".join(ran.calls)))
    assert runs[0] == runs[1]
    assert PROBE not in runs[1][1] + runs[1][2] + runs[1][3]


# --------------------------------------------------------------------------- the tools (dfr-fetch, dfr-run)


# The tools' globals and their functions' own variables since batch E (STYLE rule 45; the map is
# test_fetch_scripts.TOOLS_RENAMED): dfr-fetch's NEW_FORM to SSM_STATUS, and BLOCK, the commands'
# lines (EXIT_CODE, ONCE, headline and once went with the fetch's one screen: the 2026-12-19 retest).
TOOLS_GLOBALS = ("NEW_FORM", "COMMAND_ID", "MESSAGE", "SSM_STATUS", "BLOCK")
TOOLS_LOCALS = ("text", "lead", "word", "line", "count", "glyph", "next", "arg", "state", "key",
                "value", "color", "by_you", "answer", "summary", "cut", "esc", "off", "script", "fetcher", "pattern",
                "stamp", "code")
# What dfr-run sets in upper case: the commands' lines, and the prefixes and the export it hands
# dfr-fetch and the script (STYLE rule 45: so ${!key-} reads a value's name only); since tools 6
# (G04) also what it hands a script with the asks mark: its tools, name, log, the person's own
# values, --yes, --local, and DFR_SCREEN=1 (fd 5 is the screen).
RUN_SETS = {"BLOCK", "DFR_RUN", "DFR_COLOR", "AWS_DEFAULT_OUTPUT", "LC_ALL", "TEARDOWN", "IFS", "DFR_TOOLS",
            "DFR_NAME", "DFR_LOG", "DFR_OWN", "DFR_YES", "DFR_LOCAL", "DFR_SCREEN"}


def _tool_texts() -> dict[str, str]:
    """dfr-fetch for the service's file, a rehearsal's and off the host (no host id), and dfr-run."""
    from .test_fetch_scripts import REGION, REHEARSAL

    return {"dfr-fetch": setup_cmd.fetch_script(INSTANCE, REGION),
            "dfr-fetch-rehearsal": setup_cmd.fetch_script(INSTANCE, REGION, REHEARSAL),
            "dfr-fetch off the host": setup_cmd.fetch_script(None, REGION),
            "dfr-run": setup_cmd.run_script()}


def _code(text: str) -> str:
    """``text`` with its comment lines and the literal text of its quoted strings blanked (single
    quotes, $'…', double quotes; a $(…) or ${…} inside double quotes, and a $NAME there, stay code),
    newlines kept: what is left is the shell's own words (an awk program's l= or f= is no variable
    of the tool's; the values' heading's NAME=value is text)."""
    out = list(text)

    def blank(start: int, end: int) -> None:
        for at in range(start, min(end, len(out))):
            if out[at] != "\n":
                out[at] = " "

    for found in re.finditer(r"^[ \t]*#.*$", text, re.M):
        blank(found.start(), found.end())
    text = "".join(out)
    stack, depths, at = ["code"], [], 0
    expansion = re.compile(r"\$(?:[A-Za-z_]\w*|[0-9#?@*!$-])")
    while at < len(text):
        char, mode = text[at], stack[-1]
        if mode == "double":
            if char == "\\":
                blank(at, at + 2)
                at += 2
            elif char == '"':
                stack.pop()
                at += 1
            elif text.startswith(("$(", "${"), at):
                stack.append("cmd" if text[at + 1] == "(" else "brace")
                depths.append(0)
                at += 2
            elif (name := expansion.match(text, at)) is not None:
                at = name.end()
            else:
                blank(at, at + 1)
                at += 1
            continue
        if char == "\\":
            at += 2
        elif char == "'":
            ansi, end = at > 0 and text[at - 1] == "$", at + 1
            while text[end] != "'":
                end += 2 if ansi and text[end] == "\\" else 1
            blank(at + 1, end)
            at = end + 1
        elif char == '"':
            stack.append("double")
            at += 1
        elif text.startswith(("$(", "${"), at):
            stack.append("cmd" if text[at + 1] == "(" else "brace")
            depths.append(0)
            at += 2
        else:
            if mode == "cmd" and char == "(":
                depths[-1] += 1
            elif mode == "cmd" and char == ")" and depths[-1]:
                depths[-1] -= 1
            elif (mode == "cmd" and char == ")") or (mode == "brace" and char == "}"):
                stack.pop()
                depths.pop()
            at += 1
    assert stack == ["code"], stack
    return "".join(out)


def _assigned(code: str) -> set[str]:
    """The names ``code`` (``_code``'s) assigns, ``NAME=`` or ``NAME+=``, a prefix's too."""
    return set(re.findall(r"(?<![\w$#!.:/-])([A-Za-z_]\w*)\+?=(?!=)", code))


def test_the_code_scanner_keeps_the_shell_s_words_only() -> None:
    """``_code`` on the shapes the tools have: an awk program and a sed one in single quotes, a
    heading in double quotes with a $(…) and a ${…} in it, $'…' with an escaped quote, nested
    quotes inside ${…}, a comment with an apostrophe."""
    code = _code("\n".join([
        "# the host's line: X=1",
        "  whole() { [[ -e $script && \"$(awk 'NF{l=$0}END{print l}' \"$script\")\" == x ]]; }",
        "  echo $'\\n'\"${esc:+${esc}1m}the values (NAME=value before):$off\"; a=$'it\\'s' b=1",
        "  stamp=$(date -u); echo \"${stamp#\"$(date -u +%F) \"}\"; own+=(\"$key=$(printf %q \"$value\")\")",
        "  sed 's/x=y/z/'; ONCE=\" once it finishes\" EXIT_CODE=7"]))
    assert _assigned(code) == {"a", "b", "stamp", "own", "ONCE", "EXIT_CODE"}, code
    assert "$script" in code and "${esc:+${esc}1m}" in code and "$off" in code and "$key" in code
    assert "NAME" not in code and "l=" not in code and "X=1" not in code and "x=y" not in code


@pytest.mark.parametrize("tool", sorted(_tool_texts()))
def test_no_variable_of_the_tools_has_one_letter_but_i_and_r(tool: str) -> None:
    """Every name the tools declare, loop over, read or assign is a whole word, but the host's
    instance and Region that a person may give on the line (``I=… R=… ./dfr-fetch clone``), which
    the protocol keeps; dfr-run has none at all."""
    code = _code(_tool_texts()[tool])
    names = {*_declared(code), *_looped(code), *_read(code), *_assigned(code)}
    short = {name for name in names if len(name) == 1 and name != "_"}
    assert short == (set() if tool == "dfr-run" else {"I", "R"}), (tool, short)


def test_the_renamed_names_are_gone_from_the_tools() -> None:
    from .test_fetch_scripts import TOOLS_RENAMED

    for tool, text in _tool_texts().items():
        code = _code(text)
        kind = "dfr-run" if tool == "dfr-run" else "dfr-fetch"
        for old in {*TOOLS_RENAMED["both"], *TOOLS_RENAMED[kind]} - {"I", "R"}:
            assert _uses(code, old) == [], (tool, old)
        for new in {name for renamed in (*TOOLS_RENAMED["both"].values(), *TOOLS_RENAMED[kind].values())
                    for name in renamed}:
            assert _uses(code, new) or new in _declared(code) or new in _looped(code), (tool, new)


def test_dfr_run_assigns_no_uppercase_variable_but_block() -> None:
    """dfr-run's own variables are lowercase: in upper case it sets only BLOCK (the commands' lines)
    and what it hands on (DFR_RUN=1 to dfr-fetch; DFR_COLOR, AWS_DEFAULT_OUTPUT, the exported
    TEARDOWN and tools 6's DFR_ names to the script; LC_ALL=C to sed; IFS= to read), so its
    ${!key-} reads nothing of its own: a value's name only."""
    assigned = _assigned(_code(setup_cmd.run_script()))
    assert {name for name in assigned if not name.islower()} == RUN_SETS


def test_no_name_of_the_tools_is_a_value_a_protocol_name_or_the_shell_s() -> None:
    """The tools' new names against every form's values, the protocol (exactly: bash's names are
    case-sensitive, and dfr-fetch's local next is no NEXT) and what the shell, the AWS CLI and the
    programs the tools call read (in either case); each global is assigned by the tools and each
    local declared local in them."""
    values = set().union(*(_values(script) for script in FORMS.values()))
    assert set(TOOLS_GLOBALS) & values == set() and set(TOOLS_GLOBALS) & set(PROTOCOL) == set()
    assert [name for name in (*TOOLS_GLOBALS, *TOOLS_LOCALS) if _protected(name)] == []
    codes = [_code(text) for text in _tool_texts().values()]
    assert set(TOOLS_GLOBALS) <= set().union(*(_assigned(code) for code in codes))
    assert set(TOOLS_LOCALS) <= {name for code in codes for name in _declared(code)}
    assert all(name.isupper() for name in TOOLS_GLOBALS) and all(name.islower() for name in TOOLS_LOCALS)


# The tools' runs whose screens the probe compares (test_fetch_scripts' tools 5 cases): a whole
# fetch and run, dfr-fetch's refusal and its incomplete states, the question, the dry run, --local.
TOOLS_PROBED_CASES = ["the stream, fetched packed and run", "a whole fetch, dfr-fetch alone",
                      "expired credentials, dfr-fetch", "a clock AWS refuses", "a form the host does not have",
                      "a form whose text is no script", "Pending, dfr-fetch", "InProgress, dfr-run",
                      "the host's error, dfr-run", "a cut copy and the copy fetched before",
                      "the dry run, values set by you", "no typed", "yes typed", "the copy here, --local",
                      "no copy here, --local", "a form these tools do not know"]


@pytest.mark.parametrize("name", TOOLS_PROBED_CASES)
def test_the_tools_read_no_new_name_from_the_environment(tmp_path: Path, name: str) -> None:
    """Each run of this host's tools twice, once as it is and once with every new name of the
    tools (globals and locals) exported, as a person's shell might have one: the same exit, screens,
    aws calls, requests and files, and the probe's value nowhere in them."""
    from dataclasses import replace

    from .test_fetch_scripts import _run_tools, _tools5_case, shell_or_skip

    shell = shell_or_skip("bash")
    case = _tools5_case(name)
    probe = tuple((variable, PROBE) for variable in (*TOOLS_GLOBALS, *TOOLS_LOCALS))
    runs = [_run_tools(shell, tmp_path / which, "now", replace(case, env=(*extra, *case.env)))
            for which, extra in (("plain", ()), ("probed", probe))]
    assert runs[0] == runs[1]
    assert runs[1][0] == case.code and PROBE not in repr(runs[1])
