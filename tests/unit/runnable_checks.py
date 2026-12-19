# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Runtime checks that a printed command runs as printed (D108), for every group's tests.

- ``problems(commands)``: the ``Command`` values a report, an error or a screen carries.
- ``rendered_problems(text)``: a rendered screen: the command lines under ``→``, ``next:`` and
  ``then:``, at indent 4, wrapped with `` \\`` past 76 columns (R4, R5), a block of 2 or more
  lines between its copy markers (R-A of the 2026-12-08 output batch); with
  ``strict_width=True`` every line of the screen fits 76 columns (S27). A host screen's columns
  are terminal cells (``output.cells``, V2-16: a Hangul name, ``·`` and ``→`` take 2); an admin
  script's output (``script=True``) counts code points, as bash does.
- ``printed_problems(text)``: what an admin script printed, or the admin shell's bootstrap block
  (H15): no line over 76 columns unless it is one word, a command that goes on ends in `` \\``, no
  raw tab (H16). The admin shell counts code points (bash's ``${#}``), not cells.
- ``problems_in(text)``: the ``dfr`` commands named in a text (today's actions and hints).

A ``dfr`` command must parse through ``main.parse_args`` as the wrapper passes it on (deploy/dfr
puts the configuration file first; ``logs`` is the parser's like every other command, and the
wrapper hands its journal options to journalctl). On top of parsing, a command printed for a
person (§3.9, S4):

- **with-yes**: it carries no confirmation (``--yes``) unless it is ``Command.confirmed`` (a
  non-terminal preview's ``next: …, confirmed:``, an error shown to someone already using the
  flag, rendered ``…, confirmed:`` too, a script's line); ``rollback --apply`` without ``--yes``
  is none since it asks in a terminal (rank 9 of the 2026-12-09 CLI benchmark); ``rollback
  --apply`` and ``state unfreeze --yes`` also need ``--reason``, confirmed or not;
- **old-names**: it is no old name (a ``surface.rewrite`` that returns a notice; a bare noun such
  as ``dfr admin dlq`` is fine);
- **run-check**: it is no ``dfr run --check`` without ``--json`` (people run ``dfr check``, S40);
- **shell-write**: a ``dfr shell … -c "SQL"`` without ``--write`` holds SQL that only reads
  (``runnable.reads_only``, S39).

Until their owners convert them, a module's data file (``tests/unit/d108/<module>.txt``) tolerates
what it still prints: ``<word> <snippet>``, the word one of ``with-yes``, ``old-names``,
``run-check``, ``shell-write``, or ``removed`` (a printed form that no longer parses and has no
alias, ``dfr rollback --drill``), for a command that holds the snippet. ``test_runnable.py``'s
static scans tolerate a module's own lines. The checks of a rendered screen or a built command
tolerate every data file's lines (``tolerate=None``): what built the command is not known there.
``tolerate=()`` is strict. No line is left after step 3 (§8.8).
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import io
import re
import shlex
from collections.abc import Collection, Iterable, Iterator, Sequence
from pathlib import Path
from typing import Optional

from dsql_fallback_replicator.cli import surface
from dsql_fallback_replicator.cli.output import cells
from dsql_fallback_replicator.runnable import OPERATOR_PLACEHOLDERS, Command, Where, reads_only

WRAPPER_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"
# A placeholder for a value: <table>, <instance-id>.
PLACEHOLDER = re.compile(r"<[a-z][\w ./-]*>")
# Ends the clause a command is in: "then dfr init, then ...".
PUNCTUATION = ",;:.)"
# The wrapper's own option, before the command (deploy/dfr; batch D, D10): a rehearsal's context.
CONTEXT_OPTION = re.compile(r"--config[ =][A-Za-z0-9][A-Za-z0-9_-]{0,63}(?: |$)")
SHELL_OPERATORS = {">", ">>", "<", "|", "&&", "||", ";"}
# "the dfr wrapper", "dfr is": the wrapper named in prose, not a command.
PROSE_AFTER_DFR = r"(?!(?:wrapper|is|and|user|group)\b)"
# The program itself is not on PATH (install.sh puts dfr there) and needs the configuration and
# the env file: only the one message about running it without the wrapper may name it.
PROGRAM_COMMAND = re.compile(r"\bdsql-fallback-replicator (?:configure|setup|init|run|status|verify|tables|rollback"
                             r"|activity|shell|admin)\b")
# A command word alone: "next: tables", "next: init (...)", or an action that is only the word
# (format_error prints it after next:).
COMMAND_WORD = re.compile(r"(?:^|next: )(?:configure|setup|init|run|status|verify|tables|rollback|activity|shell"
                          r"|admin)(?= \(|$)")
# There is no snapshot command: a table is made equal to DSQL with admin resync.
SNAPSHOT = re.compile(r"\b(?:with|take|run|from) a snapshot\b")
# Parsed, then refused by the command: one of these must be given.
NEEDS_ONE_OF = {("admin", "checkpoint", "reset"): ("--shard", "--all"),
                ("admin", "dlq", "replay"): ("--id", "--table", "--all"),
                ("admin", "dlq", "purge"): ("--id", "--replayed", "--all"),
                ("admin", "transactions", "ack"): ("--tx", "--all")}
# Parsed, then refused by the command without the other: rollback --apply, unfreeze --yes (FE7).
# A confirmed command's rule (a person's carries neither flag: with-yes), checked on every one.
NEEDS_REASON = {("rollback",): "--apply", ("admin", "state", "unfreeze"): "--yes"}
# Color, so that a colored screen is checked as it reads.
ANSI = re.compile(r"\x1b\[[0-9;]*m")
WIDTH = 76
# A Command that starts with one of these is a replicator command without dfr in front: the
# registry's commands and old names, and the program itself.
BARE_WORDS = frozenset({leaf.path[0] for leaf in surface.LEAVES if leaf.path}
                       | {alias.old[0] for alias in surface.ALIASES} | {"dsql-fallback-replicator"})
# The data files' tolerance words (the module docstring). removed tolerates a parse problem.
TOLERANCE_WORDS = ("with-yes", "old-names", "run-check", "shell-write", "removed")
# (word, snippet): a problem of the word's kind in a command that holds the snippet.
Tolerance = tuple[str, str]
DATA = Path(__file__).resolve().parent / "d108"
# The options of psql and mysql that take the SQL to run (dfr shell turns -c into -e for mysql).
_SQL_OPTIONS = ("-c", "--command", "-e", "--execute")


@functools.cache
def data_tolerances() -> tuple[Tolerance, ...]:
    """Every data file's tolerance lines: what the checks of a rendered screen allow until the
    module that prints it is converted."""
    found: list[Tolerance] = []
    for path in sorted(DATA.glob("*.txt")):
        for raw in path.read_text(encoding="utf-8").splitlines():
            word, _, snippet = raw.strip().partition(" ")
            if word in TOLERANCE_WORDS and snippet.strip():
                found.append((word, snippet.strip()))
    return tuple(found)


def _tolerance(tolerate: Optional[Collection[Tolerance]]) -> Collection[Tolerance]:
    return data_tolerances() if tolerate is None else tolerate


def _tolerated(kind: str, text: str, tolerate: Collection[Tolerance]) -> bool:
    word = "removed" if kind == "parse" else kind
    return any(given == word and snippet in text for given, snippet in tolerate)


def _subcommands(parser: argparse.ArgumentParser) -> Optional[dict[str, argparse.ArgumentParser]]:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return dict(action.choices)
    return None


def parser_commands() -> set[str]:
    """The program's top-level commands, as the parser has them now."""
    from dsql_fallback_replicator.cli.main import build_parser

    return set(_subcommands(build_parser()) or {})


def _command_path(words: list[str]) -> tuple[str, ...]:
    """The command words at the start of ``words``: ("admin", "dlq", "replay")."""
    from dsql_fallback_replicator.cli.main import build_parser

    parser, path = build_parser(), []
    for word in words:
        choices = _subcommands(parser)
        if choices is None or word not in choices:
            break
        parser, path = choices[word], [*path, word]
    return tuple(path)


def _parser_at(path: Sequence[str]) -> Optional[argparse.ArgumentParser]:
    """The parser of the command ``path`` names, or None when the parser has no such command."""
    from dsql_fallback_replicator.cli.main import build_parser

    parser = build_parser()
    for word in path:
        choices = _subcommands(parser)
        if choices is None or word not in choices:
            return None
        parser = choices[word]
    return parser


# An alias's old words (surface.ALIASES) -> its new command: an old name is read with the options
# of the command it now is (dfr tables --all), so that the old-names check sees it whole.
_OLD_PATHS = {alias.old: alias.new for alias in surface.ALIASES}
_OLD_PREFIXES = {old[:i] for old in _OLD_PATHS for i in range(1, len(old))}


def command_words(rest: str) -> list[str]:
    """The words of the command at the start of ``rest`` (what follows "dfr "), up to where it
    ends: a word the parser would not read (the prose after it), punctuation that ends a clause,
    an opening parenthesis or the end of the line. An old name (an alias) is read as its new
    command. A leading ``--config NAME`` is the wrapper's (a rehearsal's context, STYLE rule 39):
    kept, and the command read after it."""
    from dsql_fallback_replicator.cli.main import build_parser

    context = CONTEXT_OPTION.match(rest)
    if context:
        return [*context.group(0).replace("=", " ").split(), *command_words(rest[context.end():])]
    lexer = shlex.shlex(rest.split("\n", 1)[0], posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    words: list[str] = []
    path: list[str] = []                 # the command words read so far
    parser: argparse.ArgumentParser = build_parser()
    positionals: list[argparse.Action] = []
    wants_value = False
    while True:
        try:
            word = lexer.get_token()
        except ValueError:               # an apostrophe in the prose after the command
            return words
        if not word or word.startswith("(") or word in SHELL_OPERATORS:
            return words
        if "{}" in word and not wants_value:
            return [*words, word]        # an f-string's command word or options: known at run time only
        ends = word[-1] in PUNCTUATION
        word = word.rstrip(PUNCTUATION) if ends else word
        if wants_value:
            words.append(word)
            wants_value = False
        elif word.startswith("-"):
            action = parser._option_string_actions.get(word.split("=", 1)[0])
            words.append(word)
            wants_value = action is not None and action.nargs != 0 and "=" not in word
        else:
            choices = _subcommands(parser)
            old = (*path, word)
            if choices is not None and word not in choices and (old in _OLD_PATHS or old in _OLD_PREFIXES):
                words.append(word)       # an old name, or the start of one (dfr password set)
                path.append(word)
                aliased = _parser_at(_OLD_PATHS[old]) if old in _OLD_PATHS else None
                if aliased is not None:
                    parser = aliased
                    positionals = [a for a in parser._actions
                                   if not a.option_strings and not isinstance(a, argparse._SubParsersAction)]
            elif choices is not None and (word in choices or not words):
                words.append(word)       # a command, or a word the parser refuses as one
                if word not in choices:
                    return words
                parser = choices[word]
                path.append(word)
                positionals = [a for a in parser._actions
                               if not a.option_strings and not isinstance(a, argparse._SubParsersAction)]
            elif positionals and (positionals[0].choices is None or word in positionals[0].choices):
                positionals.pop(0)
                words.append(word)
            else:
                return words
        if ends:
            return words


# The guides and the runbook dfr help TOPIC reads (cli.topics): this checkout's, so that a topic
# printed or documented must name a section of them.
_DOCS = str(Path(__file__).resolve().parents[2] / "docs")


def _parse(words: list[str]) -> Optional[str]:
    from dsql_fallback_replicator.cli import topics
    from dsql_fallback_replicator.cli.main import parse_args

    error = io.StringIO()
    installed, topics.DOCS = topics.DOCS, _DOCS
    with contextlib.redirect_stderr(error), contextlib.redirect_stdout(io.StringIO()):
        try:
            parse_args([WRAPPER_CONFIG, *words])
        except SystemExit as stop:
            if stop.code:
                lines = error.getvalue().strip().splitlines() or ["refused"]
                # An unknown command is an error block (STYLE rule 23): its first line says what.
                said = [line.removeprefix("error: ") for line in lines if line.startswith("error: ")]
                return said[0] if said else lines[-1].split(": error: ")[-1]
        finally:
            topics.DOCS = installed
    return None


def _shell_sql(words: Sequence[str]) -> Iterator[str]:
    """The SQL a ``dfr shell`` command's words give psql or mysql to run."""
    for i, word in enumerate(words):
        if word in _SQL_OPTIONS:
            if i + 1 < len(words):
                yield words[i + 1]
        elif word.startswith(("--command=", "--execute=")):
            yield word.partition("=")[2]
        elif word[:2] in ("-c", "-e") and len(word) > 2 and not word.startswith("--"):
            yield word[2:]


def _operator_sql(command: str) -> bool:
    """Whether every SQL text of a ``dfr shell`` command is the person's own to write, one of
    ``OPERATOR_PLACEHOLDERS`` (``'<your SQL>'``, ``'<SQL 1>; <SQL 2>'``: dfr shell's usage errors'
    fixes, G12-16): whether it only reads is theirs to say, so no shell-write problem."""
    from dsql_fallback_replicator.runnable import without_context

    try:
        words = without_context(shlex.split(command)[1:])
    except ValueError:
        return False
    if words[:1] != ["shell"]:
        return False
    sql = list(_shell_sql(words))
    return bool(sql) and all(text in OPERATOR_PLACEHOLDERS for text in sql)


def command_problems(words: list[str], *, confirmed: bool = False) -> list[tuple[str, str]]:
    """(kind, why) for each reason ``dfr <words>`` does not run as printed for a person (or, when
    ``confirmed``, for a script). The kinds: ``parse`` (the parser refuses it; nothing else is
    checked then), ``needs`` (the command refuses it: one of its options, or --reason, is missing),
    and the four of §3.9: ``with-yes``, ``old-names``, ``run-check``, ``shell-write``. A leading
    ``--config NAME`` is the wrapper's: the program gets the words after it."""
    from dsql_fallback_replicator.runnable import without_context

    words = without_context(words)
    if words == ["--version"]:
        return []
    problem = _parse(words)
    if problem:
        return [("parse", problem)]
    new, notice = surface.rewrite(words)
    path = _command_path(new)
    given = {w.split("=", 1)[0] for w in new if w.startswith("-")}
    found: list[tuple[str, str]] = []
    needs = NEEDS_ONE_OF.get(path)
    # ``--help`` needs none of them: a usage error's next (HELP-1, the 2026-12-07 output review).
    if needs and not given & set(needs) and "--help" not in given:
        found.append(("needs", f"needs one of {', '.join(needs)}"))
    if notice:
        found.append(("old-names", f"an old name: {notice.removeprefix('note: ')}"))
    if not confirmed and "--yes" in given:
        found.append(("with-yes", "carries --yes: for a person it asks instead "
                                  "(Command.confirmed only for a script's or a preview's line)"))
    flag = NEEDS_REASON.get(path)
    if flag and flag in given and "--reason" not in given:
        found.append(("needs", f"{' '.join(path)} {flag} needs --reason"))
    if path[:1] == ("run",) and "--check" in given and "--json" not in given:
        found.append(("run-check", "dfr run --check is the machine's (with --json): a person runs dfr check"))
    if path[:1] == ("shell",) and "--write" not in given:
        found += [("shell-write", f"the read-only shell refuses {sql!r}: it needs --write")
                  for sql in _shell_sql(new) if not reads_only(sql)]
    return found


def parse_problem(words: list[str]) -> Optional[str]:
    """Why ``dfr <words>`` is refused by the parser or by the command for a missing option, or
    None. The checks of a person's command (with-yes, old-names ...) are ``command_problems``'."""
    found = [why for kind, why in command_problems(words, confirmed=True) if kind in ("parse", "needs")]
    return found[0] if found else None


def printed_commands(text: str) -> Iterator[tuple[str, bool]]:
    """Every dfr command in ``text``, and whether it was between backticks."""
    for number, part in enumerate(text.split("`")):
        if number % 2 == 1 and part.startswith("dfr "):
            yield part, True
            continue
        # Not the value of a short option: install -g dfr, sudo -u dfr.
        for found in re.finditer(rf"(?<![\w./-])(?<!-[a-z] )dfr {PROSE_AFTER_DFR}(?=[a-z-])", part):
            words = command_words(part[found.end():])
            yield " ".join(["dfr", *(shlex.quote(w) if " " in w else w for w in words)]), False


def dynamic(command: str) -> bool:
    """An f-string's {} other than an option's value: its words are only known at run time."""
    words = command.split()
    return any("{}" in word and (word != "{}" or not words[i - 1].startswith("--"))
               for i, word in enumerate(words) if i)


def _dfr_problems(command: str, *, confirmed: bool = False) -> list[tuple[str, str]]:
    """``dfr ...`` whole (a Command's text): the words up to the first shell operator, checked. An
    f-string's time (``--since {}``, ``--to {}``) is a time: the options read one (STYLE rule 38)."""
    from dsql_fallback_replicator.timeinput import ISO_EXAMPLE

    timed = re.sub(r"(--to |--since )\{\}", rf"\g<1>{ISO_EXAMPLE}", command)
    try:
        words = shlex.split(timed.replace("{}", "X"))[1:]
    except ValueError as exc:
        return [("shell", f"the shell cannot read it: {exc}")]
    cut = [i for i, word in enumerate(words) if word in SHELL_OPERATORS]
    return command_problems(words[:cut[0]] if cut else words, confirmed=confirmed)


def problems_in(text: str, *, backticks_allowed: bool = False, filled_later: Sequence[str] = (),
                tolerate: Optional[Collection[Tolerance]] = None) -> list[str]:
    """What keeps the commands named in ``text`` from running as printed. A text is for a person:
    none of its commands is confirmed."""
    tolerance = _tolerance(tolerate)
    found = [f"{m.group(0)!r}: the program is not on PATH, dfr is" for m in PROGRAM_COMMAND.finditer(text)]
    found += [f"{m.group(0)!r} without dfr" for m in COMMAND_WORD.finditer(text)]
    found += [f"{m.group(0)!r}: there is no snapshot command (admin resync)" for m in SNAPSHOT.finditer(text)]
    for command, quoted in printed_commands(text):
        if quoted and not backticks_allowed:
            found.append(f"`{command}` between backticks")
        placeholder = PLACEHOLDER.search(command)
        if placeholder and placeholder.group(0) not in filled_later:
            found.append(f"{command!r} leaves {placeholder.group(0)} to fill in")
        if dynamic(command):
            continue
        found += [f"{command!r}: {why}" for kind, why in _dfr_problems(command)
                  if not _tolerated(kind, command, tolerance)]
    return found


def problems(commands: Iterable[Command], *, here: Optional[Where] = "host",
             known_placeholders: Sequence[str] = (), tolerate: Optional[Collection[Tolerance]] = None) -> list[str]:
    """What keeps each command from running as printed: a backtick or a newline, a placeholder
    other than the operator's own (``OPERATOR_PLACEHOLDERS``) or ``known_placeholders``, a ``dfr``
    command that does not parse as the wrapper passes it on or that its command refuses (a missing
    ``--all``, a rollback --apply without ``--reason``), one of §3.9's four (a person's
    command with ``--yes``, an old name, ``dfr run --check``, a read-only shell's write; also
    ``./dfr-run … --yes``), an ``aws`` command without ``--region``, a command for the host marked
    for the admin shell or the other way round, a replicator command without ``dfr`` in front
    (``admin dlq``), and systemctl or journalctl for the service. ``here``: where the screen is
    read; a command for the other machine is fine (the renderer tags it). ``tolerate``: the module
    docstring."""
    del here
    tolerance = _tolerance(tolerate)
    allowed = (*OPERATOR_PLACEHOLDERS, *known_placeholders)
    found = []
    for command in commands:
        text = command.text
        if "`" in text or "\n" in text:
            found.append(f"{text!r}: a backtick or a newline")
            continue
        for placeholder in PLACEHOLDER.findall(text):
            if placeholder not in allowed:
                found.append(f"{text!r} leaves {placeholder} to fill in")
        first = text.split(" ", 1)[0]
        if first == "dfr":
            if command.where != "host":
                found.append(f"{text!r}: dfr runs on the host, not in the {command.where}")
            elif not dynamic(text):
                theirs = _operator_sql(text)
                found += [f"{text!r}: {why}"
                          for kind, why in _dfr_problems(PLACEHOLDER.sub("X", text), confirmed=command.confirmed)
                          if not _tolerated(kind, text, tolerance) and not (kind == "shell-write" and theirs)]
        elif first == "aws":
            if not re.search(r"(?:^| )--region(?:[ =]|$)", text):
                found.append(f"{text!r}: an aws command without --region")
            if command.where != "admin shell":
                found.append(f"{text!r}: aws commands run in the admin shell")
        elif text.startswith("cd ~/dfr-setup"):
            if command.where != "admin shell":
                found.append(f"{text!r}: dfr-fetch and dfr-run are in the admin shell")
            if "--yes" in text.split() and not command.confirmed and not _tolerated("with-yes", text, tolerance):
                found.append(f"{text!r}: carries --yes: for a person dfr-run asks instead (Command.confirmed only "
                             "for a script's line)")
        elif first in BARE_WORDS:
            found.append(f"{text!r}: without dfr (the program is not on PATH, dfr is)")
        elif first in ("systemctl", "journalctl"):
            found.append(f"{text!r}: the service's own commands go through dfr (dfr start, dfr logs)")
    return found


_LABEL = re.compile(r"^(?P<indent> *)(?P<label>→|next:|then:)(?P<rest>.*)$")
_TAG = re.compile(r"^ \[(?P<where>host|admin shell)\]")
# The note over confirmed commands (the non-terminal preview's next:, prompt.confirmed_note, and a
# refusal's fix of a command typed with its flag, output.command_lines): its commands carry their
# flag. Its form is "<note>, confirmed:" (wrapped, the comma ends the line above), or "confirmed:"
# alone after the label and its tag: a note that only ends in the word ("once it is confirmed:")
# is a person's.
_CONFIRMED = re.compile(r"(?:, |^ (?:\[(?:host|admin shell)\] )?)confirmed:$")
# A dry run's screen (line 1 "dry run: nothing changed (no terminal to ask in)", or the piped form):
# its next: is the --yes form of the command, so its commands are confirmed whatever the label
# says. dfr-run's dry run names the Region and account there instead ("next: [admin shell] create
# them in <Region>, account <id>:", G04-prepare-dry-run), which leaves no room for the word.
_DRY_RUN = re.compile(r"^dry run: nothing changed \(")
# The copy markers around a block of 2 or more command lines (R-A of the 2026-12-08 output batch):
# ASCII, 2 columns left of the commands, dashes to column 76 exactly; the header counts the lines
# between them.
_COPY_MARKER = re.compile(r"^(?P<indent> *)-- (?:copy from here: (?P<lines>[\d,]+) lines?|to here) -+$")


# dfr-run's NAME='value' line (STYLE rule 8, V2): a value in single quotes, spaces and all, is one
# shell word, which no break keeps whole when pasted (three or more security group ids in
# HOST_GROUPS pass 76 columns; the review of V1-V7, COPY-1).
_QUOTED_VALUE = re.compile(r"[A-Z][A-Z0-9_]*='[^']*'")


def _one_word(line: str) -> bool:
    text = line.strip().removesuffix(" \\")
    return len(text.split()) <= 1 or bool(_QUOTED_VALUE.fullmatch(text))


def rendered_problems(text: str, *, here: Where = "host", strict_width: bool = False,
                      tolerate: Optional[Collection[Tolerance]] = None, script: bool = False) -> list[str]:
    """A rendered screen's command blocks (R4, R5, R8): under a ``→``, ``next:`` or ``then:`` line
    that ends in ``:``, each command on lines of its own at indent 4, continued at indent 6 after a
    line ending in `` \\``, no line longer than 76 columns unless it is one word; the label line
    names no command itself (D1); and each command passes ``problems()``, for the machine its
    tag names (``here`` when it has none). Under a label whose note ends in ``, confirmed:`` (the
    non-terminal preview's ``next:``, a refusal's fix of a command typed with its flag) the
    commands are confirmed. A block's copy markers (``-- copy from here: N lines ---`` before it,
    ``-- to here ---`` after it) are passed over and checked: 2 columns left of the commands, to
    column 76 exactly, the count the lines between them. ``strict_width``: every line of
    the screen, prose and titles too, fits 76 columns unless it is one word (S27, §8.8). A host
    screen's columns are cells (V2-16); ``script``: an admin script's output, whose columns are
    code points, as bash's ``${#}`` counts them. And the asking-last rule
    (``asking_guard.text_problems``): a command that asks is the last line of its block."""
    lines = ANSI.sub("", text).splitlines()
    found: list[str] = []
    columns = len if script else cells
    if strict_width:
        found += [f"line {n}: {line.strip()!r}: {columns(line)} columns, more than {WIDTH}"
                  for n, line in enumerate(lines, 1) if columns(line) > WIDTH and not _one_word(line)]
    number = 0
    dry_run = False
    while number < len(lines):
        line = lines[number]
        dry_run = dry_run or bool(_DRY_RUN.match(line))
        label = _LABEL.match(line)
        number += 1
        if not label:
            continue
        rest = label.group("rest")
        # A long note wraps: the label line goes on until a line ends in ":" (at most 3 more). An
        # indented note goes on past a line that only happens to end in ":" (a clause of the note,
        # "... with --force:"), up to the command line at indent 4 below it.
        more = 0
        while rest and (not rest.endswith(":") or label.group("indent")) and more < 3 \
                and number + more < len(lines):
            following = lines[number + more]
            if not following.strip() or _LABEL.match(following) or _command_line(following) \
                    or following.startswith("More:") or _COPY_MARKER.match(following):
                break
            if label.group("indent") and not following.startswith(" " * (len(label.group("indent")) + 2)):
                break                   # an item's note goes on at its text: a line left of it is not the note
            more += 1
            rest += " " + following.strip()
        if rest.endswith(":"):
            number += more
        for command, _ in printed_commands(rest):
            found.append(f"line {number}: {command!r} shares the line with {label.group('label')}")
        tagged = _TAG.match(rest)
        where: Where = tagged.group("where") if tagged else here  # type: ignore[assignment]
        if rest and not rest.endswith(":"):
            continue                    # a note without commands
        confirmed = bool(_CONFIRMED.search(rest)) or dry_run
        header = _COPY_MARKER.match(lines[number]) if number < len(lines) else None
        first = number + 1 if header else number
        if header:
            found += _marker_problems(header, number + 1, opening=True)
            number += 1
        commands: list[str] = []
        while number < len(lines) and _command_line(lines[number]):
            parts = [lines[number]]
            number += 1
            while parts[-1].endswith(" \\"):
                if number >= len(lines) or not lines[number].startswith("      ") \
                        or lines[number].startswith("       "):
                    found.append(f"line {number}: {parts[-1].strip()!r} goes on, but no line at indent 6 follows")
                    break
                parts.append(lines[number])
                number += 1
            if not strict_width:
                for part in parts:
                    if columns(part) > WIDTH and not _one_word(part):
                        found.append(f"{part.strip()!r}: {columns(part)} columns, more than {WIDTH}")
            commands.append(" ".join(part.strip().removesuffix(" \\").rstrip() for part in parts))
        if header:
            # A shell block (the bootstrap block's if ... fi) goes on at a deeper indent: its lines
            # are the block's too, up to the trailer.
            while number < len(lines) and lines[number].startswith("    "):
                number += 1
            between = number - first
            trailer = _COPY_MARKER.match(lines[number]) if number < len(lines) else None
            if trailer is None or trailer.group("lines") is not None:
                found.append(f"line {number}: the block under {line.strip()!r} has no '-- to here' after it")
            else:
                found += _marker_problems(trailer, number + 1, opening=False)
                number += 1
            said = header.group("lines")
            if said is not None and int(said.replace(",", "")) != between:
                found.append(f"line {first}: '-- copy from here' says {said} lines, {between} follow")
            if between < 2:
                found.append(f"line {first}: copy markers around a block of {between} line (1 line has none)")
        if not commands:
            found.append(f"line {number}: {line.strip()!r} has no command below it at indent 4")
        found += problems([Command(c, where, confirmed=confirmed) for c in commands if "`" not in c],
                          tolerate=tolerate)
        found += [f"{c!r}: a backtick" for c in commands if "`" in c]
    # The asking-last rule (asking_guard): a command that asks is the last line of its block.
    from . import asking_guard

    return found + asking_guard.text_problems(text)


def _marker_problems(marker: re.Match[str], number: int, *, opening: bool) -> list[str]:
    """A copy marker's form: before the block it counts its lines (``-- copy from here: N
    lines``), after it ``-- to here``; at indent 2, over the indent-4 commands; dashes to column 76."""
    found: list[str] = []
    text = marker.group(0)
    if opening != (marker.group("lines") is not None):
        found.append(f"line {number}: {text.strip()!r} where a '-- {'copy from here' if opening else 'to here'}' goes")
    if len(marker.group("indent")) != 2:
        found.append(f"line {number}: {text.strip()!r} at indent {len(marker.group('indent'))}, not 2")
    if len(text) != WIDTH:
        found.append(f"line {number}: {text.strip()!r} ends at column {len(text)}, not {WIDTH}")
    return found


def _command_line(line: str) -> bool:
    """A line at exactly indent 4: where a command starts (D1)."""
    return line.startswith("    ") and len(line) > 4 and line[4] != " "


# The first word of a line that is a command: what the admin shell is told to run.
_COMMAND_START = re.compile(r"^(?:dfr|aws|sudo|cd|grep|sed|mkdir|bash|sh|tee|cat|chmod|\./\S+|[A-Z][A-Z0-9_]*=\S*|"
                            r"\(\S*)(?: |$)")


def printed_problems(text: str) -> list[str]:
    """What an admin script printed (the stub aws in setup_harness), or the bootstrap block (H15):
    every line at most 76 columns, unless it is one word (an ARN) with its indent; a command line
    followed by its continuation (2 columns deeper) ends in `` \\``; a line ending in a backslash
    has a space before it and a line after it; no raw tab (H16)."""
    lines = ANSI.sub("", text).splitlines()
    found = []
    for number, line in enumerate(lines, 1):
        if "\t" in line:
            found.append(f"line {number}: a raw tab in {line!r}")
        if len(line) > WIDTH and not _one_word(line):
            found.append(f"line {number}: {len(line)} columns, more than {WIDTH}: {line!r}")
        if line.endswith("\\"):
            if not line.endswith(" \\"):
                found.append(f"line {number}: no space before the backslash: {line!r}")
            if number == len(lines) or not lines[number].strip():
                found.append(f"line {number}: goes on, but nothing follows: {line!r}")
            continue
        stripped = line.lstrip()
        indent = len(line) - len(stripped)
        following = lines[number] if number < len(lines) else ""
        # A copy marker after a note (a citation's "(runbook, ...):" starts as a subshell would) is no
        # continuation: it opens the block under it (R-A).
        deeper = len(following) - len(following.lstrip()) == indent + 2 and following.strip() \
            and not _COPY_MARKER.match(following)
        if _COMMAND_START.match(stripped) and deeper and not stripped.endswith(("|", "&&", "||")):
            found.append(f"line {number}: the command goes on without ' \\': {line!r}")
    return found
