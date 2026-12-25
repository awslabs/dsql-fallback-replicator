# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The guides and the README against the code (D31, D34, D48 and §3.14 of the P1 design).

- The English and the Korean guide give the same commands: their code blocks are equal, and
  their headings have the same structure (the Korean titles are translated). A Korean heading
  the tool cites keeps the English title, so that a citation can be searched for (NS18), and
  both guides mark the machine with the screens' tags (CRIT-12).
- Every ``dfr`` command they and the README show parses and passes its handler's option checks
  (``documented_commands``), and every admin-shell script they name is one ``dfr-fetch`` gets.
- The guides use the command surface's names only (§8.7): every ``dfr`` command in them passes
  §3.9's four checks (no old name, no ``--yes`` or ``rollback --apply`` unless the passage names
  scripts, no ``dfr run --check`` for people, no write in a read-only shell), with no
  ``DOCS_PENDING`` entry; the main path is 8 typed commands (§2.7); the rehearsal is
  ``dfr rollback --dry-run`` and no "drill" is left.
- The output they quote is the tool's: each quoted block has fragments that are in it and in the
  code that prints it.
- Every ``(getting started, <title>)`` and ``(runbook, <title>)`` the code prints is a heading.
- A quoted screen is wrapped as the tool wraps it (``output.glued``): no code block line cuts a
  ``(getting started, …)`` or ``(runbook, …)`` citation, or ends in a date whose time starts the
  next line.
- A quoted screen is laid out as the tool prints it without a terminal (the 2026-12-08 output
  batch): every block of 2 or more command lines between the tool's copy markers, one blank line
  before a screen's first ``next:`` and none before ``then:``, dfr-run's and the scripts' parts one
  blank line apart; the guides say once, in each language, what the markers are and what a
  terminal colors, and no escape code is in a document.
- Parts B and C stay short: at most 6 bash blocks (15 before P1, 13 before the command surface).
  If the guide needs more, the bound is raised on purpose, not by drift.
- No alarm is left in the docs (the user's decision D-F, D48), and both guides state the risk
  that was accepted with it.
"""

from __future__ import annotations

import re
import unicodedata
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.runnable import FETCH_FORMS, fetch_command, run_command

ROOT = Path(__file__).resolve().parents[2]
GUIDE = ROOT / "docs" / "getting-started.md"
KOREAN = ROOT / "docs" / "getting-started.ko.md"
README = ROOT / "README.md"
RUNBOOK = ROOT / "docs" / "runbook.md"
DOCUMENTS = (GUIDE, KOREAN, README)


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def code_blocks(text: str, *, dedented: bool = False) -> list[tuple[str, list[str]]]:
    """Each fenced block: its language and its lines, stripped (a block inside a list item is
    indented). ``dedented``: only the fence's indent is taken off, so the indent inside the block
    stays (the bootstrap block's if/then structure is in it)."""
    blocks: list[tuple[str, list[str]]] = []
    language: Optional[str] = None
    lines: list[str] = []
    fence = ""
    for line in text.splitlines():
        if line.strip().startswith("```"):
            if language is None:
                language, lines = line.strip()[3:], []
                fence = line[:len(line) - len(line.lstrip())]
            else:
                blocks.append((language, lines))
                language = None
        elif language is not None:
            lines.append(line.removeprefix(fence).rstrip() if dedented else line.strip())
    assert language is None, "a code block is not closed"
    return blocks


def section(text: str, heading: str) -> str:
    """From the heading to the next heading of its level or higher."""
    level = len(heading) - len(heading.lstrip("#"))
    start = text.index(heading + "\n")
    rest = text[start + len(heading) + 1:]
    found = re.search(rf"^#{{1,{level}}} ", rest, re.M)
    return heading + "\n" + (rest[:found.start()] if found else rest)


def flat(text: str) -> str:
    return " ".join(text.split())


# --------------------------------------------------------------------------- the two guides


def test_the_guides_have_the_same_code_blocks() -> None:
    """The Korean guide translates the prose only: the commands, the placeholders and the quoted
    output are the English guide's."""
    english, korean = code_blocks(read(GUIDE)), code_blocks(read(KOREAN))
    assert len(english) == len(korean)
    for number, (en, ko) in enumerate(zip(english, korean)):
        assert en == ko, f"code block {number + 1}"


def test_the_guides_name_the_same_commands_in_their_prose() -> None:
    """§8.7: the commands are identical in both guides, the backticked ones of the prose and the
    tables too (each as often; a translation may say them in another order)."""
    from collections import Counter

    def named(path: Path) -> Counter[str]:
        return Counter(re.findall(r"`((?:dfr|cd ~/dfr-setup &&|\./dfr-\w+|sudo|aws) [^`]+)`", read(path)))

    english = named(GUIDE)
    assert sum(english.values()) > 80 and named(KOREAN) == english


def headings(text: str) -> list[tuple[int, str]]:
    found = []
    block = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            block = not block
        elif not block and re.match(r"#{1,6} ", line):
            marks = line.split(" ", 1)
            found.append((len(marks[0]), marks[1].strip()))
    return found


def _shape(title: str) -> tuple[str, ...]:
    """What a heading's translation keeps: its step or part number and its machine tag, the
    screens' own (``[host]``, ``[admin shell]``: the 2026-12-07 output review, finding CRIT-12)."""
    number = re.match(r"(?:Step (\d+)\.|(\d+)단계\.|Part ([A-F])\.|파트 ([A-F])\.)", title)
    tags = re.findall(r"\[(host|admin shell)\]", title)
    return (*(g for g in (number.groups() if number else ()) if g), *tags)


def test_the_guides_have_the_same_headings_at_each_level() -> None:
    english, korean = headings(read(GUIDE)), headings(read(KOREAN))
    assert [level for level, _ in english] == [level for level, _ in korean]
    assert [_shape(t) for _, t in english] == [_shape(t) for _, t in korean]
    steps = [int(s[0]) for s in (_shape(t) for _, t in english) if s and s[0].isdigit()]
    assert steps == list(range(1, len(steps) + 1)), steps


# --------------------------------------------------------------------------- the commands


def test_every_documented_command_runs_as_shown(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """D108 for the docs: each command parses and passes its handler's option checks. A command
    that asks in a terminal is shown without --yes where an operator types it (D35)."""
    from . import documented_commands
    from .documented_commands import commands, problem, stub_handlers

    stub_handlers(monkeypatch)
    for path in DOCUMENTS:
        # The guides are checked as they are: none of their commands is a DOCS_PENDING one (§8.8).
        with monkeypatch.context() as patch:
            if path != README:
                patch.setattr(documented_commands, "DOCS_PENDING", {})
            found = commands(read(path))
            assert len(found) > (6 if path == README else 40), path.name
            problems = [f"{command}: {why}" for command in found for why in [problem(command)] if why]
        assert problems == [], path.name
    capsys.readouterr()


# Names scripts: a --yes (or a rollback --apply) in the same sentence or table cell is a script's line.
FOR_SCRIPTS = re.compile(r"\bscripts?\b|스크립트", re.I)
# A sentence ends at ". " (or "다. ") before the next one's first letter, backtick or bracket.
SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z`(\[*가-힣])")


def guide_commands(text: str) -> list[tuple[str, bool]]:
    """Every ``dfr`` command of a guide and whether the sentence or table cell it is in names
    scripts: a code block's line (what an operator types or the tool prints: never), or a
    backticked command."""
    from .documented_commands import commands

    blocks = "\n".join(line for _, lines in code_blocks(text) for line in ["```", *lines, "```"])
    found = [(command, False) for command in commands(blocks)]
    prose, block = [], False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            block = not block
            prose.append("")
        elif not block:
            prose.append(line)
    units: list[str] = []
    for paragraph in re.split(r"\n\s*\n", "\n".join(prose)):
        lines = paragraph.splitlines()
        units += [cell for line in lines if line.startswith("|") for cell in line.split("|")]
        units += SENTENCE_END.split(" ".join(line.strip() for line in lines if not line.startswith("|")))
    for unit in units:
        found += [(command, bool(FOR_SCRIPTS.search(unit))) for command in re.findall(r"`(dfr [^`]+)`", unit)]
    return found


def test_a_yes_counts_as_a_script_s_only_in_the_sentence_or_cell_that_names_scripts() -> None:
    text = ("The clone's script runs first. Then type `dfr start --yes`.\n\nScripts give `dfr stop --yes`.\n\n"
            "| for scripts | `dfr start --yes` |\n| by hand | `dfr verify --yes` |\n\n"
            "스크립트는 `dfr init --yes`를 준다. 손으로는 `dfr teardown --yes`를 입력한다.\n")
    assert guide_commands(text) == [("dfr start --yes", False), ("dfr stop --yes", True),
                                    ("dfr start --yes", False), ("dfr verify --yes", False),
                                    ("dfr init --yes", True), ("dfr teardown --yes", False)]


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_guides_use_the_new_names_only(path: Path) -> None:
    """§3.9's checks for a person's command, strict (§8.7): no old name (dfr tables, dfr activity,
    dfr disable, dfr restart, dfr config show ...), no --yes or rollback --apply unless the passage
    names scripts, no dfr run --check for people (dfr check), no write in a read-only shell."""
    from .documented_commands import words_of
    from .runnable_checks import command_problems

    found = guide_commands(read(path))
    assert len(found) > 60 and any(scripts for _, scripts in found)
    problems = []
    for command, scripts in found:
        words = [word for word in words_of(command) if not re.fullmatch(r"\[[^]]*\]", word)]
        problems += [f"{command}: {why}" for _, why in command_problems(words, confirmed=scripts)]
    assert problems == []
    # The checks are on: each kind is found where it is.
    shown = {"dfr tables": "old-names", "dfr start --yes": "with-yes", "dfr run --check": "run-check",
             'dfr shell target -c "DELETE FROM app.t"': "shell-write"}
    for command, kind in shown.items():
        assert [k for k, _ in command_problems(words_of(command))] == [kind], command


# The main path (§2.7): from the configuration to the teardown, without the installation and
# without watching and the dry run. Each bash block there is one paste; the bootstrap block of
# Create the AWS resources is one. Part F's 4 (a new fallback on the same host, V5 of 2026-12-08)
# comes after the teardown: it is no part of the main path.
MAIN_PATH = {
    GUIDE: ("### Step 2. Write the configuration [host]", "### Step 3. Create the AWS resources [admin shell]",
            "### Step 5. Create the clone [admin shell]", "### Step 7. Start replication [host]",
            "### The real rollback", "## Part F. Taking the fallback down (runbook (m))"),
    KOREAN: ("### 2단계. 설정 작성 (Write the configuration) [host]",
             "### 3단계. AWS 리소스 만들기 (Create the AWS resources) [admin shell]",
             "### 5단계. 클론 만들기 (Create the clone) [admin shell]", "### 7단계. 복제 시작 (Start replication) [host]",
             "### 실제 롤백 (The real rollback)",
             "## 파트 F. fallback 해체 (Taking the fallback down) (runbook (m))"),
}
TYPED = ["dfr configure", "DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local",
         "cd ~/dfr-setup && ./dfr-run clone", "dfr start", "dfr rollback", "dfr stop --disable", "dfr teardown",
         "cd ~/dfr-setup && ./dfr-run teardown"]


def part(text: str, heading: str) -> str:
    """``section``, for a text whose code blocks hold lines that start with ``#`` (a script's
    header): from the heading to the next heading of its level or higher outside a block."""
    level = len(heading) - len(heading.lstrip("#"))
    lines = text.splitlines()
    start = lines.index(heading)
    block = False
    for number in range(start + 1, len(lines)):
        if lines[number].strip().startswith("```"):
            block = not block
        elif not block and re.match(rf"#{{1,{level}}} ", lines[number]):
            return "\n".join(lines[start:number])
    return "\n".join(lines[start:])


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_main_path_is_8_typed_commands(path: Path) -> None:
    text = read(path)
    typed = []
    for heading in MAIN_PATH[path]:
        shown = part(text, heading)
        for language, lines in code_blocks(shown.split("\n**4. ")[0] if heading == MAIN_PATH[path][-1] else shown):
            if language != "bash":
                continue
            if any("aws ssm send-command" in line for line in lines):
                # The bootstrap: one paste; its last if runs it (the block stops at its first failure).
                typed.append(next(line for line in lines if line.startswith("DFR_TOOLS_ONLY=yes ")))
                continue
            typed += [line for i, line in enumerate(lines) if i == 0 or not lines[i - 1].endswith("\\")]
    assert typed == TYPED
    # Cut at Part F's 4 only: it is there, after the AWS part, with its own block.
    after = part(text, MAIN_PATH[path][-1]).split("\n**4. ")
    assert len(after) == 2 and "dfr configure" in [line for _, lines in code_blocks(after[1]) for line in lines]


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_bootstrap_block_is_the_one_dfr_configure_prints(path: Path) -> None:
    """D108 for the docs' one block of the admin shell's own: the tool's, with the operator's two
    values to fill in, in the guide and the Korean guide (the runbook cites the guide's since
    re-test batch 5, D-07). Compared with the indent inside the block, which since the
    first-failure change carries its if/then structure (2 and 4)."""
    from dsql_fallback_replicator.runnable import admin_shell_setup

    [block] = [lines for language, lines in code_blocks(read(path), dedented=True)
               if language == "bash" and any("aws ssm send-command" in line for line in lines)]
    assert block == admin_shell_setup("<instance-id>", "<region>")


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_rehearsal_is_the_dry_run_and_no_drill_is_left(path: Path) -> None:
    """S44, S45: dfr rollback --dry-run, its status reason, and no drill (the word or the option)."""
    text = read(path)
    assert "dfr rollback --dry-run" in [line for _, lines in code_blocks(text) for line in lines]
    [row] = [line for line in text.splitlines() if line.startswith("| `dry_run_overdue` |")]
    assert "`dfr rollback --dry-run`" in row
    assert "no rollback dry run for 30 days" in row or path == KOREAN
    assert not re.search(r"drill|드릴", text, re.I)


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_guides_say_what_the_read_only_shell_is(path: Path) -> None:
    """S22: read-only session settings, a guard against mistakes and not a security boundary."""
    text = flat(read(path))
    said = (("read-only session settings", "guard against mistakes", "not a security boundary") if path == GUIDE
            else ("읽기 전용 세션 설정", "실수를 막는", "보안 경계가 아니다"))
    for words in said:
        assert words in text, words


# The Reference part's sections Part A points at (the guide's trim of 2026-12-21): the idle session
# tips of the Admin shell row, and the new admin shell of "Where each command runs".
IDLE_SESSIONS = {GUIDE: "### Idle sessions", KOREAN: "### 유휴 세션"}
NEW_ADMIN_SHELL = {GUIDE: "### A new admin shell", KOREAN: "### 새 관리용 셸"}
WHERE_COMMANDS_RUN = {GUIDE: "### Where each command runs", KOREAN: "### 명령을 실행하는 곳 (Where each command runs)"}


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_reference_says_how_a_new_admin_shell_gets_the_tools(path: Path) -> None:
    """Benchmark rank 7 (d), batch C (STYLE rule 36): the guides say how a new admin shell gets the
    tools (dfr setup tools, and the blocks of clone, stream and teardown that write them first),
    CloudShell's Region and its 120 days, and no VPC environment (the More: line is gone since the
    screen redesign of 2026-12-18); and, for idle sessions, the same Region and, on the host,
    Session Manager's idle timeout (up to 60 minutes) or tmux (README's row has only what the admin
    shell needs and its policy command since re-test batch 11, STYLE rule 36). Since the trim of
    2026-12-21 both are sections of the Reference part, which the Admin shell row and "Where each
    command runs" link to."""
    text = read(path)
    said = flat(section(text, IDLE_SESSIONS[path]))
    assert ("same Region" in said or "같은 리전" in said) and "tmux" in said and "60" in said, said
    assert f"(#{_slug(IDLE_SESSIONS[path][4:])})" in _admin_shell_row(text)
    said = flat(section(text, NEW_ADMIN_SHELL[path]))
    for words in ("`dfr setup tools`", "`dfr setup clone`", "`dfr setup stream`", "`dfr setup teardown`",
                  "120", "VPC", "`./dfr-run clone`"):
        assert words in said, words
    assert f"(#{_slug(NEW_ADMIN_SHELL[path][4:])})" in section(text, WHERE_COMMANDS_RUN[path])


def test_the_admin_shell_scripts_are_the_ones_dfr_fetch_gets() -> None:
    """`./dfr-fetch <form>` and `./dfr-run <form>` are written as the tool prints them: the forms
    only, never ``setup``, the preparation's old name (S7), which no document names since re-test
    batch 11. No exception since tools 5: the bootstrap block's run for a host before the rename (the review
    of 2026-12-08, M1) is gone with the packed transport (STYLE rule 9)."""
    printed = {c.text for form in FETCH_FORMS for c in (fetch_command(form), run_command(form))}
    for path in DOCUMENTS:
        text = read(path)
        # A command: at a line's start, in backticks or after &&; a screen's prose may name the tool
        # ("NAME=value in front of ./dfr-run changes one").
        for form in re.findall(r"(?:^\s*|`|&& )(?:[A-Z_]+=\S+ )*\./dfr-(?:fetch|run) ([\w-]+)", text, re.M):
            assert form in FETCH_FORMS, (path.name, form)
        for line in re.findall(r"cd ~/dfr-setup && (?:[A-Z_]+=\S+ )*\./dfr-(?:fetch|run) [\w-]+", text):
            assert re.sub(r"(?<=&& )(?:[A-Z_]+=\S+ )+", "", line) in printed, (path.name, line)
    assert re.search(r"CUTOVER_AT=\S+ \./dfr-run clone", read(GUIDE))


def _source_text() -> str:
    """The code that prints the screens, with Python's adjacent string literals joined: a quoted
    line or a citation is often two literals."""
    paths = sorted((ROOT / "src").rglob("*.py")) + [ROOT / "deploy" / "install.sh", ROOT / "deploy" / "dfr"]
    text = "\n".join(read(p) for p in paths)
    return re.sub(r"""["']\s*\n\s*[rbf]*["']""", "", text)


# The fragments of each quoted output block, keyed by the block's first line: each is in the block
# and in the code that prints it. A new quoted block needs an entry.
QUOTED: dict[str, tuple[str, ...]] = {
    "done: installed 0.1.0, commit 7f3e2a1": (
        "done: installed ", "next: [host] write the configuration:", "dfr configure"),
    # The walkthrough's questions (G03), then line 1 and the bootstrap block under next:.
    "$ dfr configure": (
        "a new configuration: Enter takes the answer in [brackets]",
        "Target engine (aurora-mysql or aurora-postgresql)", "Where does the replicator write?",
        "a clone of the original Aurora cluster, made on the cut over day",
        "a database that exists now, used as it is (no clone)",
        "Writer endpoint of the original Aurora cluster", "Name for the clone",
        "Where should the replicator read the target's password?",
        "the admin user's Secrets Manager secret: its ARN comes next",
        "ARN of the original cluster's admin user secret", "DSQL schemas to replicate, comma-separated",
        " (empty: all)", "SNS topic ARN for alerts (empty: no alerts)",
        "the configuration is written", ", for a clone made on the cut over day",
        "create the AWS resources", "mkdir -p ~/dfr-setup && cd ~/dfr-setup"),
    # The preparation (G04): the preview, its question, line 1 (counting the preview's rows:
    # decision A of the 2026-12-20 retest, test_the_quoted_end_lines_count_as_their_previews), then
    # the clone in the admin shell.
    "would create in us-east-1, account 111122223333 (billed from now on):": (
        "(billed from now on)", "Kinesis stream", "CDC role", "from DSQL cluster ", "host policy",
        "parameter group", "Type yes to ", "(Enter cancels)", " AWS resources are ",
        "once the migration's replication has stopped", "./dfr-run clone"),
    # A stop (G04): where and why on line 1, the done and to do rows, the line that runs it again.
    "stopped at the Kinesis stream: this shell's AWS credentials expired": (
        "this shell's AWS credentials expired", "nothing yet",
        "renew this shell's AWS credentials, then run it again", "./dfr-run prepare", "prepare.log"),
    # The clone (G05): the preview with its two ! rows, the question, the pinned cutover_at, the
    # deadline of the first start.
    "$ cd ~/dfr-setup && ./dfr-run clone": (
        "admin secret", "managed by RDS", "security group", "(if needed)",
        "the application must have stopped writing to ",
        "yes pins cutover_at: move the application to DSQL after it, not before",
        "Type yes once the migration's replication has stopped (Enter cancels)",
        "the application may write to DSQL from now on", "is ready", "start replication before ", "dfr start"),
    # The first start (G06): init's changes as preview rows, the question, line 1, the wait.
    "$ dfr start": (
        "for replication (one way)", "new schema", " in DSQL, with the table ", "new database",
        "_dfr_meta on the clone", "dropped trigger", "' definitions (", "a rollback restores",
        "prepare it and replicate ", "replication is on", "wait until every table is compared",
        "dfr status --wait"),
    # G07: one state on line 1, the tables on a ✗ row, next: to the help on deciding.
    "$ dfr status": (
        "replication is current; every table matches DSQL", "only in rows replication never wrote",
        "decide which side is right; read how", "verify_mismatch"),
    # G10-06: the preview, the reason, one word, line 1, the ! row, the writer endpoint.
    "$ dfr rollback": (
        "becomes the application's", "frozen; what DSQL commits after that stays in DSQL", "created again",
        "Why do you roll back? (recorded with the rollback)", "hand the database over", "(Enter cancels)",
        "is the application's database now", "before it takes the load, set backup retention, readers, monitoring",
        "once it is ready, point the application at this writer endpoint"),
    # The host part (G11-01..03): the clone's choice first, the preview, the word, the AWS part next.
    "$ dfr teardown": (
        ": keep it, or delete it with the fallback?", "delete it too", "(Enter keeps it)",
        "replication, and keep it off at boot", "saved trigger definition", "the DSQL canary",
        ", in the AWS part", "take the fallback down", "take the host part down", "the host part is taken down",
        "delete the AWS resources", "./dfr-run teardown"),
    # The AWS part (G11-06, G11-10): every delete by its kind, the final snapshot kept, line 1 with
    # what it deleted (decision A of the 2026-12-20 retest), the left rows.
    "$ cd ~/dfr-setup && ./dfr-run teardown": (
        "DSQL CDC stream", "(deletion protection off first)", "-dfr-final-", "(kept, billed)", "would delete ",
        "(cannot be undone)", "Type teardown to delete ", "done: the fallback is taken down", " deleted",
        "(billed)", "(running)"),
    # dfr alone once both parts are done (G02): the move-away block of a new fallback.
    "$ dfr": (
        "the fallback is taken down", "for a new fallback, move its files away and configure again",
        "D=$E/taken-down-", 'sudo mkdir "$D" &&'),
    # Batch F's review (F-UX-12): the access script's ending (getting started, Grant access to an
    # existing database).
    "✓ ingress rule sgr-0123456789abcdef0 on sg-0aaa1111bbbb2222c: tcp 3306": (
        "ingress rule ", " (tagged dfr:ingress-of=", "the replicator host reaches ",
        "recorded on the host: config.d/50-access.yaml", ": [host] see now what ",
        "s owner must change (read-only):", "then: [host] once nothing replicates from ",
        " into DSQL, start replication:", "access ready: ", ", port "),
}


def test_the_quoted_output_is_the_tool_s() -> None:
    """Each fragment is in the block and in the code that prints it, as it is: the guides need no
    ``DOCS_PENDING`` entry (§8.8)."""
    source = _source_text()
    quoted = [lines for language, lines in code_blocks(read(GUIDE))
              if language != "bash" and not lines[0].startswith("application ──")]
    assert sorted({lines[0] for lines in quoted}) == sorted(QUOTED)
    for lines in quoted:
        block = flat("\n".join(lines))
        for fragment in QUOTED[lines[0]]:
            assert fragment in block, (lines[0], fragment)
            assert fragment in source, (lines[0], fragment)


# Decision A of the 2026-12-20 retest: an end whose subject is a set of AWS resources counts them,
# the preparation's as many as its preview's rows, the AWS part of the teardown's as its preview's
# "would delete N" (each of those rows deleted). The prose and the runbook's blocks say the same.
_PREPARED = re.compile(r"^done: (\d+) AWS resources are (?:created|up to date)(?: \(\d+[hms](?: \d+[ms])?\))?$")
_TAKEN_DOWN = re.compile(r"^done: the fallback is taken down \((\d+) deleted(?:, \d+[hms](?: \d+[ms])?)?\)$")


@pytest.mark.parametrize("path", (GUIDE, KOREAN, RUNBOOK), ids=lambda p: p.name)
def test_the_quoted_end_lines_count_as_their_previews(path: Path) -> None:
    """The preparation's ``done: 5 AWS resources are created (2m 14s)`` under a preview of 5 rows,
    the AWS part's ``done: the fallback is taken down (7 deleted, 14m 47s)`` under ``would delete
    7``; no quote is left of the uncounted ends, ``done: the AWS resources are …`` and a bare
    ``done: the fallback is taken down (14m 47s)``. A screen's count is what the scripts print:
    ``setup_cmd._prepare_end_lines`` and ``setup_forms._finish_lines``."""
    text = read(path)
    prepared = taken_down = 0
    for _, lines in code_blocks(text):
        for at, line in enumerate(lines):
            if (found := _PREPARED.match(line)) is not None:
                head = next(i for i in range(at, -1, -1) if lines[i].startswith("would create"))
                rows = [row for row in lines[head + 1:at] if row and not row.startswith("Type ")]
                assert int(found.group(1)) == len(rows), (path.name, line, rows)
                prepared += 1
            if (found := _TAKEN_DOWN.match(line)) is not None:
                head = next(lines[i] for i in range(at, -1, -1) if lines[i].startswith("would delete "))
                assert head.startswith(f"would delete {found.group(1)} in "), (path.name, line, head)
                taken_down += 1
    assert (prepared, taken_down) == ((0, 1) if path == RUNBOOK else (1, 1)), path.name
    assert "done: the AWS resources are" not in flat(text)
    assert not re.search(r"done: the fallback is taken down \(\d+m", text), path.name
    source = _source_text()
    assert 'show lead "done: $STEPS AWS resources are $HOW$TOTAL"' in source
    assert 'total="$STEPS_DONE deleted${total:+, $total}"' in source


# F6 (G11-12's safety_kept): bare dfr says `done: the fallback is taken down` as soon as the
# Kinesis stream is gone, so after a stopped AWS part whose host policies were deleted it can say
# so while the clone is still deleting and the parameter group is left; the AWS part's rerun
# fetches its script from this host. Part F gates removing dfr from the host, and moving its
# configuration away, on the AWS part's own end, never on what bare dfr says.
TAKEN_DOWN_GATE = {
    GUIDE: ("## Part F. Taking the fallback down (runbook (m))", (
        "- dfr on the host, once the AWS part in the admin shell ended with `done: the fallback is taken down` "
        "([runbook (m), step 5](runbook.md#m-taking-the-fallback-down)), or the host itself;",
        "**4. A new fallback on the same host** [host]. Once the AWS part ended with "
        "`done: the fallback is taken down`, `dfr` gives the block that moves",
        "Run `dfr configure` again only once both parts are done"),
        ("once `dfr` says", "Once both parts are done, `dfr` says so")),
    KOREAN: ("## 파트 F. fallback 해체 (Taking the fallback down) (runbook (m))", (
        "- 호스트의 dfr(관리용 셸의 AWS 부분이 `done: the fallback is taken down`으로 끝난 뒤, "
        "[runbook (m)의 5단계](runbook.md#m-taking-the-fallback-down)), 또는 호스트 자체",
        "**4. 같은 호스트에서 새 fallback** [host]. AWS 부분이 `done: the fallback is taken down`으로 끝나면 "
        "`dfr`이 ",
        "`dfr configure`는 두 부분이 다 끝난 뒤에만 다시 실행한다"),
        ("`dfr`이 `done: the fallback is taken down`을 보여 준 뒤", "두 부분이 다 끝나면 `dfr`이 그렇게 말하고")),
    RUNBOOK: ("### (m) Taking the fallback down", (
        "5. [host] Remove dfr from the host, or terminate the host, only once the AWS part ended with "
        "`done: the fallback is taken down` (`dfr` alone then says the same).",),
        ("only once `dfr` alone says",)),
}


@pytest.mark.parametrize("path", (GUIDE, KOREAN, RUNBOOK), ids=lambda p: p.name)
def test_the_host_files_wait_for_the_aws_part_s_own_end(path: Path) -> None:
    """F6: the host's dfr and its configuration's files go only once the AWS part in the admin
    shell ended with ``done: the fallback is taken down``; the WARNING before ``dfr configure``
    stays, and bare dfr is no gate."""
    heading, kept, gone = TAKEN_DOWN_GATE[path]
    text = flat(section(read(path), heading))
    for passage in kept:
        assert passage in text, passage
    for passage in gone:
        assert passage not in text, passage


def test_a_pending_command_is_checked_as_its_replacement(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """``dfr rollback --drill`` is gone (S44): a document that still shows it passes only while
    ``DOCS_PENDING`` names its replacement."""
    from . import documented_commands
    from .documented_commands import commands, pending, problem, stub_handlers

    stub_handlers(monkeypatch)
    found = commands("Rehearse it:\n\n```bash\ndfr rollback --drill\n```\n")
    assert found == ["dfr rollback --drill"]
    monkeypatch.setattr(documented_commands, "DOCS_PENDING", {"rollback --drill": "rollback --dry-run"})
    assert pending(found[0]) == "dfr rollback --dry-run"
    assert problem(found[0]) is None
    monkeypatch.setattr(documented_commands, "DOCS_PENDING", {})
    assert problem(found[0]) == "the CLI rejects it"
    capsys.readouterr()


# --------------------------------------------------------------------------- citations (D31)

_TAGS = re.compile(r"\s*(?:\[(?:host|admin shell)\]|\(recommended\)|\(runbook \([a-z]\)\)"
                   r"|\((?:only with )?`[^`]+`(?:일 때만)?\))\s*$")
# ``Step 3b. ``: a step only some configurations take (batch F's access), between two numbered ones.
_PREFIX = re.compile(r"^(?:Step \d+[a-z]?\. |Part [A-Z]\. |\([a-z]\) )")


def titles(path: Path) -> set[str]:
    """A heading as the tool cites it: without its ``Step N.``, ``Part X.`` or ``(x)`` prefix and
    its trailing tags."""
    found = set()
    for _, title in headings(read(path)):
        title = _PREFIX.sub("", title)
        while _TAGS.search(title):
            title = _TAGS.sub("", title)
        found.add(title)
    return found


CITATION = re.compile(r"\((getting started|runbook), ([A-Z][^()]*(?:\([^()]*\)[^()]*)*)\)"
                      r"|[\"'](getting started|runbook), ([A-Z][^\"'()]*)[\"']")


def citations() -> list[tuple[str, str]]:
    found = []
    for match in CITATION.finditer(re.sub(r"\s*\n\s*(?:#\s*)?", " ", _source_text())):
        document = match.group(1) or match.group(3)
        title = " ".join((match.group(2) or match.group(4)).split())
        found.append((document, title))
    return found


def test_every_section_the_tool_cites_is_a_heading() -> None:
    known = {"getting started": titles(GUIDE), "runbook": titles(RUNBOOK)}
    cited = citations()
    assert ("getting started", "Create the AWS resources") in cited and ("runbook", "Infrastructure") in cited
    missing = sorted({(document, title) for document, title in cited
                      if title not in known[document] and title.split(", ")[0] not in known[document]})
    assert missing == []


def test_the_guide_keeps_the_titles_the_tool_cites() -> None:
    """§3.14's list: the tool's output cites these, so the guide keeps them as headings. The first
    init and the conversion's try are part of Start replication now (dfr start, §2.7)."""
    assert {"Before you begin", "Install on the host", "Write the configuration", "Create the AWS resources",
            "Create the clone", "Start replication", "Rolling back to Aurora",
            "Taking the fallback down"} <= titles(GUIDE)
    assert not {"The first init", "Try the conversion without writing"} & titles(GUIDE)
    assert not {title for title in titles(GUIDE) if "step" in title.lower() and "Step" not in title}


def test_the_korean_guide_keeps_the_english_title_the_tool_cites() -> None:
    """NS18 (the 2026-12-07 output review): the screens cite the English titles only (D31), so
    each Korean heading that a screen cites keeps that title in brackets after its translation
    (``### 5단계. 클론 만들기 (Create the clone) [admin shell]``): a Korean reader finds it by
    searching for the citation."""
    cited = {title.split(", ")[0] for document, title in citations() if document == "getting started"}
    english, korean = headings(read(GUIDE)), headings(read(KOREAN))
    kept = []
    for (_, en), (_, ko) in zip(english, korean):
        title = _PREFIX.sub("", en)
        while _TAGS.search(title):
            title = _TAGS.sub("", title)
        if title in cited:
            assert f"({title})" in ko, (title, ko)
            kept.append(title)
    assert sorted(kept) == sorted(cited)


def test_no_text_cites_a_step_number() -> None:
    """Step numbers drift (step 6 went away in P1): the tool cites titles (D31), dfr alone too, and no
    printed text says ``(step N)`` (re-test batch 3, Q-24: this reverses other23)."""
    from .test_visual_wording import _printed

    assert not re.search(r"\((?:getting started|runbook),? step \d", _source_text(), re.IGNORECASE)
    assert [text for text in _printed() if re.search(r"\(step \d", text, re.IGNORECASE)] == []


# --------------------------------------------------------------------------- links


def _slug(title: str) -> str:
    """The anchor GitHub and GitLab give a heading."""
    text = unicodedata.normalize("NFC", title.strip().lower())
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


@pytest.mark.parametrize("path", DOCUMENTS, ids=lambda p: p.name)
def test_every_link_to_a_section_resolves(path: Path) -> None:
    text = read(path)
    runbook = {_slug(t) for _, t in headings(read(RUNBOOK))}
    own = {_slug(t) for _, t in headings(text)}
    for target, anchor in re.findall(r"\]\(((?:docs/)?runbook\.md)?#([^)\s]+)\)", text):
        assert anchor in (runbook if target else own), (path.name, target, anchor)


# --------------------------------------------------------------------------- the shape


def test_parts_b_and_c_hold_at_most_7_bash_blocks() -> None:
    """15 before P1 (FE18, OP19), 13 before the command surface (§2.7): dfr configure installs the
    configuration, the bootstrap ends in ./dfr-run prepare --local, ./dfr-run clone gets the script
    itself, and dfr start prepares, checks and samples. 7 since the asking-last rule: git clone
    asks for the user name and the token, so the install is a block of its own (pasted after it,
    its line was the user name). If more are needed, raise this on purpose."""
    text = read(GUIDE)
    parts = text[text.index("## Part B. "):text.index("## Part D. ")]
    assert len([lang for lang, _ in code_blocks(parts) if lang == "bash"]) <= 7
    # The bootstrap of step 3 is the only block that drives Session Manager by hand.
    assert len([lines for _, lines in code_blocks(text) if any("aws ssm send-command" in line for line in lines)]) == 1


@pytest.mark.parametrize("path", (GUIDE, README), ids=lambda p: p.name)
def test_english_lines_fit_120_columns(path: Path) -> None:
    """Prose and code wrap at 120; a table row is one line."""
    long = [line for line in read(path).splitlines() if len(line) > 120 and not line.startswith("|")]
    assert long == []


# A citation the line does not close, and a date at a line's end whose time starts the next line:
# what output.glued never makes (F16, NEXT-3; the 2026-12-07 output review).
_CUT_CITATION = re.compile(r"\((?:getting started|runbook),(?![^()]*\))")
_DATE_AT_END = re.compile(r"\d{4}-\d\d-\d\d$")
_TIME_FIRST = re.compile(r"^\d\d:\d\d")


@pytest.mark.parametrize("path", (*DOCUMENTS, RUNBOOK), ids=lambda p: p.name)
def test_quoted_screens_keep_citations_and_times_whole(path: Path) -> None:
    """S10/F16 keep the next: note at hang 0, so a wrap must not cut a guide citation or part a
    date from its time; the docs quote the screens as the tool prints them (output.glued)."""
    found = []
    for _, lines in code_blocks(read(path)):
        for number, line in enumerate(lines):
            if _CUT_CITATION.search(line):
                found.append(line)
            if _DATE_AT_END.search(line) and number + 1 < len(lines) and _TIME_FIRST.match(lines[number + 1]):
                found.append(f"{line} / {lines[number + 1]}")
    assert found == []
    assert _CUT_CITATION.search("next: rebuild the target from DSQL, in this order (runbook, Returning to")
    assert not _CUT_CITATION.search("(runbook, Returning to DSQL after a rollback):")


# --------------------------------------------------------------------------- copy blocks (2026-12-08)

# The screens the docs quote are plain text, as without a terminal: the copy markers around every
# block of 2 or more command lines (R-A), one blank line before a screen's first next: (R-D), and
# the admin shell's screens in sections (R-B). A fence with a language (bash) is a block to paste
# and has no markers.
_COMMAND = re.compile(r"(?:dfr|cd|aws|sudo|mkdir|\./dfr-\w+) ")


def quoted_screens(path: Path) -> list[list[str]]:
    """Each quoted screen (a fence without a language) with the indent inside it kept."""
    return [lines for language, lines in code_blocks(read(path), dedented=True)
            if not language and lines and not lines[0].startswith("application ──")]


@pytest.mark.parametrize("path", (GUIDE, KOREAN, RUNBOOK), ids=lambda p: p.name)
def test_quoted_screens_mark_their_blocks_as_the_tool_does(path: Path) -> None:
    """R-A: a marker is the tool's own (``output.copy_marker``: ASCII, dashed to column 76, 2
    columns left of its block), it counts the block's lines (a quoted block cut short with ``…``
    keeps the tool's count) and its ``-- to here`` closes it; every run of 2 or more command lines
    at indent 4 is between markers, and a 1-line block has none."""
    from dsql_fallback_replicator.cli.output import WIDTH, copy_marker, is_copy_marker

    found = []
    marked = 0
    for lines in quoted_screens(path):
        number = 0
        while number < len(lines):
            line = lines[number]
            if is_copy_marker(line) and "copy from here" in line:
                indent = len(line) - len(line.lstrip())
                end = next(i for i in range(number + 1, len(lines)) if is_copy_marker(lines[i]))
                block = lines[number + 1:end]
                said = int(re.search(r"copy from here: ([\d,]+) lines?", line).group(1).replace(",", ""))
                if "…" not in [b.strip() for b in block] and said != len(block):
                    found.append(f"{line.strip()}: {len(block)} lines")
                if line != copy_marker(said, indent=indent) or lines[end] != copy_marker(None, indent=indent):
                    found.append(f"not the tool's marker: {line!r} / {lines[end]!r}")
                if len(block) < 2 or any(len(b) - len(b.lstrip()) < indent + 2 for b in block if b.strip()):
                    found.append(f"{line.strip()}: {block}")
                assert line.isascii() and len(line) == len(lines[end]) == WIDTH
                marked += 1
                number = end + 1
                continue
            if is_copy_marker(line):
                found.append(f"a marker with no copy from here before it: {line}")
            run = number
            while run < len(lines) and lines[run].startswith("    ") and not is_copy_marker(lines[run]) \
                    and (run > number or _COMMAND.match(lines[run].strip())):
                run += 1
            if run - number >= 2 and _COMMAND.match(line.strip()) and lines[number - 1].rstrip().endswith(":"):
                found.append(f"unmarked block: {lines[number:run]}")
            number = max(run, number + 1)
    assert found == []
    assert marked >= 1


@pytest.mark.parametrize("path", (GUIDE, KOREAN, RUNBOOK), ids=lambda p: p.name)
def test_a_quoted_screen_has_one_blank_line_before_its_first_next(path: Path) -> None:
    """R-D (``output.apart``): exactly one blank line before a screen's first ``next:``, none when it
    is the screen's first line; ``then:`` follows the block before it without one. The admin
    shell's scripts print theirs the same way (R-B), and so does install.sh (F7 of the review of
    2026-12-08)."""
    found = []
    seen = 0
    for lines in quoted_screens(path):
        shown = [line.strip() for line in lines]
        firsts = [n for n, line in enumerate(shown) if re.match(r"next:(?= |$)", line)]
        if firsts and firsts[0]:
            seen += 1
            if shown[firsts[0] - 1] or (firsts[0] > 1 and not shown[firsts[0] - 2]):
                found.append(f"{lines[0]}: {lines[firsts[0] - 2:firsts[0] + 1]}")
        found += [f"{lines[0]}: a blank line before then:" for n, line in enumerate(shown)
                  if n and line.startswith("then:") and not shown[n - 1]]
        found += [f"{lines[0]}: two blank lines" for n in range(1, len(shown)) if not shown[n] and not shown[n - 1]]
    assert found == []
    assert seen >= 8


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_dfr_run_s_screens_are_quoted_in_their_sections(path: Path) -> None:
    """R-B, as the screen redesign of 2026-12-18 has it (conventions §4): an admin shell script's
    preview is ``would <verb>[ <n>] in <Region>, account <id> (<note>):`` (a delete counts its
    deletes: the 2026-12-19 retest, problem 73), its rows under it (a label and
    the thing, the things in one column), the ``!`` rows after one blank line if any, one blank
    line, then the question; no values heading and no ``NAME=value`` line. After the answer and the
    ``!`` rows it pins (the clone's cutover_at, then one blank line), line 1 is the state (``done:``
    or ``stopped at …``), followed by its ``left`` rows or by one blank line and next:."""
    header = re.compile(r"would (create|delete \d+) in us-east-1, account 111122223333 \((billed from now on|cannot "
                        r"be undone)\):")
    screens = [lines for lines in quoted_screens(path) if any(header.fullmatch(line) for line in lines)]
    assert len(screens) == 3, [lines[0] for lines in screens]
    for lines in screens:
        assert not [line for line in lines if re.match(r"\s*[A-Z_]+=\S", line)], lines
        assert not [line for line in lines if "the values it runs with" in line], lines
        top = next(n for n, line in enumerate(lines) if header.fullmatch(line))
        question = next(n for n, line in enumerate(lines) if line.startswith("Type "))
        assert lines[question].endswith(("(Enter cancels): yes", "(Enter cancels): teardown")), lines[question]
        body = lines[top + 1:question - 1]
        assert lines[question - 1] == "" and body, lines
        rows = body[:body.index("")] if "" in body else body
        marks = body[len(rows) + 1:]
        assert all(re.fullmatch(r"  \S.*?\S {2,}\S.*", row) for row in rows), rows
        column = {len(row) - len(row[2:].split("  ", 1)[1].lstrip()) for row in rows}
        assert len(column) == 1, rows
        assert all(mark.startswith("  ! ") for mark in marks), marks
        state = question + 1
        while lines[state].startswith("  ! "):
            state += 1
        state += state > question + 1 and lines[state] == ""
        end = lines[state]
        assert end.startswith(("done: ", "stopped at ")), end
        after = lines[state + 1:]
        assert (after and after[0] == "" and after[1].startswith("next: ")) or \
            all(line.startswith(("  left  ", "  ! ")) for line in after), after
    # The stop of the preparation: line 1 the state, its done and to do rows, next:, details:.
    [stop] = [lines for lines in quoted_screens(path) if lines[0].startswith("stopped at ")]
    assert stop[1].startswith("  done   ") and stop[2].startswith("  to do  ") and stop[3] == "", stop
    assert stop[4].startswith("next: [admin shell] ") and stop[-1].startswith("details: "), stop


# Step 3 of each guide, to the heading of step 4 (its quoted scripts hold lines that start with #).
STEP_3 = {GUIDE: ("### Step 3. Create the AWS resources [admin shell]", "### Step 4. "),
          KOREAN: ("### 3단계. AWS 리소스 만들기 (Create the AWS resources) [admin shell]", "### 4단계. ")}
# Step 3's table of what the admin shell prints in place of a script, in the Reference part since
# the trim of 2026-12-21; step 3 links to it.
NO_SCRIPT = {GUIDE: "### When the admin shell runs no script", KOREAN: "### 관리용 셸이 스크립트를 실행하지 않을 때"}
# What the admin shell can print in place of a script since the packed transport (STYLE rule 24),
# each in the first cell of a row of that table, as the tool prints it.
IN_PLACE_OF_A_SCRIPT = ("`stopped: no whole script came from the host`", "`gunzip is missing: install gzip`",
                        "`error: unrecognized arguments: --packed`",
                        "`error: the <form> script is N bytes, too long to come unpacked through Session Manager`")


def _admin_shell_row(text: str) -> str:
    [row] = [line for line in text.splitlines() if line.startswith(("| Admin shell |", "| 관리용 셸 |"))]
    return row


@pytest.mark.parametrize("path", (GUIDE, KOREAN), ids=lambda p: p.name)
def test_the_guides_say_what_the_packed_transport_can_print(path: Path) -> None:
    """Rule 24: the admin shell needs ``base64 --decode`` and ``gunzip`` (the prerequisites, and
    README's), and step 3's table (in the Reference part, which step 3 links to) has a row for each
    thing printed in place of a script, with dfr-fetch's decoder message; no text keeps the plain
    refusal's old "24,000 bytes"."""
    text = read(path)
    for row in (_admin_shell_row(text), _admin_shell_row(read(README))):
        assert "`base64 --decode`" in row and "`gunzip`" in row, row
    heading, after = STEP_3[path]
    step = text[text.index(heading + "\n"):text.index("\n" + after)]
    assert f"(#{_slug(NO_SCRIPT[path][4:])})" in step, path.name
    table = section(text, NO_SCRIPT[path])
    cells = [line.split(" | ")[0] for line in table.splitlines() if line.startswith("| ")]
    for said in IN_PLACE_OF_A_SCRIPT:
        assert [cell for cell in cells if said in cell], (path.name, said)
    assert "dfr-fetch needs base64 --decode and gunzip, which this shell lacks" in flat(text)
    for document in (text, read(README), read(RUNBOOK)):
        assert "24,000 bytes" not in flat(document)


def test_the_guides_say_once_what_the_markers_and_the_colors_are() -> None:
    """The guide shows screens plain; next to its first marked block it says, once in each
    language, to copy the lines between the markers and that a terminal shows the commands bold
    and the labels, tags and marks in color: a ``!`` row yellow on its whole line, the live line's
    time cyan (decision C of the 2026-12-20 retest)."""
    for path, words in ((GUIDE, ("copy the lines between the two markers", "the commands are bold", "in color",
                                 "a whole `!` row is yellow", "the running step is cyan")),
                        (KOREAN, ("두 구분 줄 사이의 줄들을 복사한다", "명령이 굵게", "색으로",
                                  "`!` 줄은 줄 전체가 노란색", "단계를 보여 주는 줄의 시간은 청록색"))):
        text = read(path)
        assert flat(text).count("`-- copy from here: <n> lines`") == 1 and "`-- to here`" in text, path.name
        for said in words:
            assert flat(text).count(said) == 1, (path.name, said)
        # Said after the first marked block (configure's end screen: the bootstrap block, 31 lines
        # since its live line and its own refusals of 2026-12-19), and the screens are plain.
        from dsql_fallback_replicator.runnable import admin_shell_setup

        first = f"-- copy from here: {len(admin_shell_setup('<instance-id>', '<region>'))} lines -"
        assert text.index("`-- copy from here: <n> lines`") > text.index(first), path.name
        assert "\x1b" not in text


# --------------------------------------------------------------------------- no alarms (D48)

ALARM = re.compile(r"alarm|알람|ReplicatorDown|CdcStreamImpaired|CdcBehindSource", re.I)


@pytest.mark.parametrize("path", (*DOCUMENTS, RUNBOOK), ids=lambda p: p.name)
def test_the_docs_name_no_alarm(path: Path) -> None:
    """The user removed the CloudWatch alarms (D-F): no step, no passage and no name is left."""
    assert [line for line in read(path).splitlines() if ALARM.search(line)] == []


LIMITATION = (
    "Nothing alerts you when the replicator or the host stops suddenly (a killed process, a lost host): the tool "
    "sets up no monitoring outside the replicator. Check `dfr status` regularly, or watch the host with your own "
    "monitoring (for example the systemd unit `dsql-fallback-replicator`, or the EC2 instance's status checks). The "
    "replicator's SNS notices (`observability.sns_topic_arn`) cover verdict changes and a stop on an error, while "
    "it can still send them. If replication or the target stays down longer than the Kinesis retention (7 days by "
    "default), the changes that expire are lost, and the clone is no longer a way back until you reload it.")
LIMITATION_KO = (
    "복제기나 호스트가 갑자기 멈추면(프로세스 강제 종료, 호스트 손실) 알려 주는 것이 없다. 도구는 복제기 밖의 감시를 만들지 않는다. `dfr status`를 정기적으로 보거나, "
    "자체 모니터링(예: systemd 유닛 `dsql-fallback-replicator`, EC2 인스턴스의 상태 검사)으로 호스트를 지켜본다. 복제기의 SNS "
    "알림(`observability.sns_topic_arn`)은 판정이 바뀔 때와 복제기가 오류로 멈출 때 온다. 단, 복제기가 아직 알림을 보낼 수 있을 때만이다. "
    "복제나 타깃이 Kinesis 보관 기간(기본 7일)보다 오래 멈춰 있으면 보관 기간이 지난 변경을 잃고, 클론은 다시 적재하기 전까지 돌아갈 곳이 아니다.")
# The sentences the runbook's Known limitations words as the guide does (the run words of
# 2026-12-24: the process is the replicator, its state replication).
LIMITATION_SHARED = ("when the replicator or the host stops", "no monitoring outside the replicator",
                     "The replicator's SNS notices", "If replication or the target stays down longer than the Kinesis "
                     "retention")


def test_both_guides_state_the_accepted_risk() -> None:
    """D48: written once in each guide, in its limitations; the other passages point there. The
    runbook's Known limitations says the same with the same words for the replicator and for
    replication."""
    assert LIMITATION in flat(section(read(GUIDE), "## Limitations worth knowing"))
    assert LIMITATION_KO in flat(section(read(KOREAN), "## 알아 둘 한계"))
    assert flat(read(GUIDE)).count("Nothing alerts you when the replicator or the host stops") == 1
    assert flat(read(KOREAN)).count("복제기나 호스트가 갑자기 멈추면") == 1
    known = flat(section(read(RUNBOOK), "## Known limitations"))
    for said in LIMITATION_SHARED:
        assert said in LIMITATION and known.count(said) == 1, said
    assert "`run`" not in LIMITATION + LIMITATION_KO + known


# --------------------------------------------------------------------------- batch D, G2

def test_error_code_takes_the_runbooks_codes_only() -> None:
    """other25 (STYLE rule 42): ``error.code`` is a code a table of the runbook explains, so
    ``RUNBOOK_CODES`` is the first column of its code tables, no more and no less."""
    from dsql_fallback_replicator.cli import topics
    from dsql_fallback_replicator.cli.report import RUNBOOK_CODES

    assert RUNBOOK_CODES == topics.codes(topics.read(str(RUNBOOK.parent))[topics.RUNBOOK])


def test_a_code_table_row_is_one_short_line_for_one_code() -> None:
    """The runbook rewrite (STYLE rule 40): a row of a code table, and of Exit codes, has at most
    280 characters (``dfr help <code>`` wraps it at 76 columns since the 2026-12-19 retest, 35:
    a few lines, not a page). A code table's row names one code, so that ``dfr help`` prints the
    row it was asked for and no other code's."""
    from dsql_fallback_replicator.cli import topics

    found = topics.tables(topics.read(str(RUNBOOK.parent))[topics.RUNBOOK])
    assert {"Status reasons", "Why replication does not start", "Exit codes"} <= {section.title for section, _ in found}
    assert [row for _, rows in found for row in rows[2:] if len(row) > 280] == []
    assert [row for section, rows in found if section.title != "Exit codes" for row in rows[2:]
            if len(topics._row_codes(row)) != 1] == []


def _takes_json(path: tuple[str, ...]) -> bool:
    """Whether ``dfr <path>`` takes ``--json``: a bare noun as its listing (``surface.rewrite``)."""
    from dsql_fallback_replicator.cli import surface

    from .runnable_checks import _parser_at

    words = [word for word in surface.rewrite(list(path))[0] if not word.startswith("-")]
    parser = _parser_at(words)
    assert parser is not None, path
    return any("--json" in action.option_strings for action in parser._actions)


def test_the_json_documents_section_names_every_command_without_one() -> None:
    """other4: the runbook says which commands write no document, and the list is the parser's."""
    from dsql_fallback_replicator.cli import surface

    text = flat(section(read(RUNBOOK), "## JSON documents"))
    named = re.search(r"\*\*No document\.\*\* (.+?) take no `--json`", text)
    assert named is not None
    listed = {tuple(name.split()) for name in re.split(r", | and ", named.group(1))}
    without = {leaf.path for leaf in surface.LEAVES if not _takes_json(leaf.path)}
    assert listed == without
    assert {("start",), ("stop",), ("teardown",)} <= without and _takes_json(()) and _takes_json(("status",))


def test_the_decision_d37_is_the_rollback_freeze() -> None:
    """other4: D37 was cited for --json and the typo suggestions; it is the freeze's decision, so
    every line that names it says freeze, rollback or cutback."""
    lines = [(path, line) for base in (ROOT / "src", ROOT / "tests" / "unit") for path in sorted(base.rglob("*.py"))
             for line in path.read_text(encoding="utf-8").splitlines() if re.search(r"\bD37\b", line)]
    assert lines and [(path.name, line) for path, line in lines
                      if not re.search(r"freeze|rollback|cutback", line, re.IGNORECASE)] == []
