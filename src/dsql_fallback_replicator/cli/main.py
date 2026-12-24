# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Command-line entry point.

Usage: ``dsql-fallback-replicator [CONFIG.yaml] [COMMAND] ...``. The configuration file comes
first so an operator types ``dsql-fallback-replicator prod.yaml status``; it may be omitted when
DFR_CONFIG is set or the command needs none. ``parse_args`` takes it out of the arguments before
argparse sees them (``split_config``), then turns an old name into its new words
(``surface.rewrite``: ``dfr tables`` is ``dfr status --tables``, with a notice ``main`` prints on
stderr). No command at all is ``dfr`` alone: what to do next.

On the replicator host the ``dfr`` wrapper (deploy/dfr) gives the file and sets
``DFR_WRAPPER=1``: the program then calls itself ``dfr`` and leaves the file out of its usage
line (H24). ``dfr --help`` lists the read-only commands and the changes of a normal day, ``dfr
admin --help`` the others (S26).

A read-only command (``surface.classify``) runs with the read-only mode on for the whole process
(``readonly.enter`` before its handler, ``leave`` after it): its file writes and process starts
outside a short allow list are refused, its connections are read-only (S2).

The 2026-12-07 output review (findings HELP-1..3, E12, E15, CRIT-01, X4): every usage error is
the leaf's usage line, argparse's message and ``next: <its words> --help`` (exit 2, status 3);
the helps' exit codes one to a line; a Kinesis outage names the network path, not the policy; a
bug names the command to run again and the GitHub issue; Ctrl-C says whether anything changed
(STYLE rule 8). Notes are lowercase fragments (STYLE rule 2). SIGHUP and SIGTERM end a person's
command the way Ctrl-C does (``Hangups``), exit 129 and 143, with the activity line and a journal
record (``journalctl -t dfr``; qw15 of the 2026-12-09 CLI benchmark); so does a terminal that went
away with no SIGHUP, found by any write to it (``terminal_gone``: a live line's, a question's, the
final screen's).

The benchmark review of 2026-12-09 (items 11 and 13): ``--set`` is taken only where it holds for
the one command (``surface.takes_set``): a command that refuses it neither accepts nor lists it,
and is refused with ``dfr config set`` as the lasting way (``set_refusal``), whether it came
before the command or after it; a read command says on stderr that the value is for it alone
(``set_note``). A word that is no command gets one offer under ``next:`` and the other close
words in ``why:`` (``surface.closest``): an admin action by its last word, a top-level word under
admin as the command it is, an intent (dryrun) as its command, a mistyped option as the option
(never a command line rebuilt). Nothing is ever run in its place; each offer is built with
``prog()`` (``suggested``).

Batch D (G2: other4, other9, other24, other25, other27 and other35 of the 2026-12-09 CLI
benchmark; STYLE rules 40, 42 and 43): every help lists ``--json`` where it is taken
(``JSON_HELP``), then its own options, then ``common options:`` (``-h``, ``--debug``,
``--no-color``, ``--set``; ``_add_common_options``); status, check, verify, rollback and start end
with their exit codes, and the three values whose form is not plain with an example (``_epilog``).
``--version --verbose`` names the parts a bug report needs (``version.detail``), and a bug's error
asks for it. A word after the hidden ``help`` that names no command is a section of the installed
guides and runbook, a runbook letter or a code (``topics``: ``dfr help 'Create the clone'``).
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import re
import signal
import sys
import textwrap
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, Optional

from .. import activity, calltrace, crash, readonly, runnable, timeinput
from ..errors import ConfigError, ReplicatorError, with_restarts
from ..exit_codes import ExitCode
from ..redact import redact
from ..runnable import (PACKED, TOOLS_ONLY, Command, checkpoint_show_command, dfr, quote,
                        rebuild_after_stream_replaced_commands)
from . import commands, surface, topics

if TYPE_CHECKING:     # imported where needed: it loads boto3, which --help and --version do not need
    from ..source.kinesis import KinesisError
from .output import color_enabled, format_error

PROG = "dsql-fallback-replicator"
WRAPPER_ENV = "DFR_WRAPPER"         # "1": run by deploy/dfr, which gives the configuration file

# The old top-level names (aliases, S7) and what an unknown command close to one is offered:
# surface.rewrite turns them into these before argparse. service is the machine's (no offer).
OLD_COMMANDS: dict[str, Optional[str]] = {old: " ".join(new) if new else None
                                          for old, new in surface.OLD_NAMES.items()}
# Words that name a command, the hidden ones (dfr help, dfr version) among them. Any other word
# before the command is the configuration file.
_COMMANDS = frozenset([*commands.DAILY_COMMANDS, "admin", *OLD_COMMANDS, *surface.HIDDEN_WORDS])
# The guides and the runbook on the host (install.sh puts them next to the program); dfr help
# TOPIC shows their sections (topics).
DOCS = topics.DOCS
# The root parser's options: the only ones that may stand between the file and the command.
# --set and the hidden --topic (dfr help TOPIC, surface.TOPIC) take a value; -h, --help, --version
# and --topic exit before any command is needed; --verbose and --json are dfr alone's.
_ROOT_OPTIONS = frozenset(["-h", "--help", "--version", "--debug", "--no-color", "--set", "--verbose", "-v",
                           "--json", surface.TOPIC])
_VALUED = frozenset(["--set", surface.TOPIC])
_HELP_OPTIONS = frozenset(["-h", "--help", "--version"])
# The options every level of the parser takes (_add_common_options), which each help lists already.
_COMMON_OPTIONS = frozenset(["-h", "--help", "--debug", "--no-color", "--set"])

# Each level of the command path keeps its own --set values: a subcommand parses into a fresh
# namespace that is copied over its parent's, so one shared destination would keep only the
# deepest level's values. parse_args() joins them in this order, which is the command-line order.
_SET_DESTS = ("overrides", "admin_overrides", "group_overrides", "sub_overrides")
_YAML_WORD = re.compile(r"\S\.ya?ml\b", re.IGNORECASE)

# dfr --help (S26): the read-only commands, then the changes of a normal day.
READ_ONLY_HELP = ("status", "check", "logs", "config")
# Its own group (the review of batch D, D-UX-6): a SQL shell reads by default, and does not enforce
# it, as the runbook's class of it says (Read-only and write commands; SQL shells).
SHELL_HELP = ("shell",)
CHANGE_HELP = ("start", "stop", "rollback")
# dfr admin --help: the setup and maintenance commands as typed, with their registry leaf.
SETUP_HELP: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("dfr configure", ("configure",)), ("dfr config set", ("config", "set")),
    ("dfr config set-password NAME", ("config", "set-password")), ("dfr init", ("init",)),
    ("dfr verify", ("verify",)), ("dfr teardown", ("teardown",)))
_RUN_EXIT = "Exit 3: restarts stopped after repeated crashes\n(dfr start clears the stop)."
# Where dfr admin --help says it in its own lines rather than the registry's one.
_ADMIN_HELP = {("config", "set"): "Change values: KEY=VALUE, KEY+=ITEM, KEY-=ITEM,\nKEY= (take it out)."}

_LEGEND = "Marks: ✓ passed   ! needs a look   ✗ blocks   · a note"
# One to a line: wrapped, "2 usage," / "configuration or previewed" read as two (HELP-2).
_EXIT_CODES = """\
exit codes:
  0  success
  1  a runtime failure, or a check said no
  2  a usage or configuration error, a change only previewed, or sudo
     would not run it (3 for status, check and dfr alone)
  3  cannot tell; a bug in dfr where 1 is an answer (verify, the dry
     run, status, dfr alone)
  4  frozen (after a rollback)
  status: 0 READY  1 DEGRADED  2 BROKEN  3 unavailable  4 FROZEN"""
_HELP_WIDTH = 76
# The last group of each command's help (other27, STYLE rule 43): -h, --debug, --no-color, --set,
# one line each in every help.
COMMON_TITLE = "common options"
# Since batch D, also a line for each AWS and database call (other5; calltrace).
# One line in the common options (STYLE rule 43): the runbook's Debug lines section says the rest.
DEBUG_HELP = "Stack traces, and each AWS and database call."
NO_COLOR_HELP = "No color; NO_COLOR=1 does the same."
# This command only (the service runs without it, and nothing is written): admin --help's
# sentence and the note a read command prints on stderr say so (set_sentence, set_note).
SET_HELP = "Use VALUE for KEY in this command only."
# --json is listed in each help that takes it (batch D, other4 of the 2026-12-09 CLI benchmark;
# STYLE rule 42), and the runbook's "JSON documents" says what the documents hold.
JSON_HELP = "One JSON document on standard output (runbook, JSON documents)."
_COLUMN = 23           # where the help of a command starts in dfr admin --help
_PROSE_WIDTH = 66      # the help's own sentences, wrapped as the design shows them (S26)


class _Formatter(argparse.RawDescriptionHelpFormatter):
    """argparse's help of each command, within 76 columns (S27)."""

    def __init__(self, prog: str, **kwargs: Any) -> None:
        kwargs["width"] = _HELP_WIDTH
        kwargs.setdefault("max_help_position", 28)
        super().__init__(prog, **kwargs)

    def _split_lines(self, text: str, width: int) -> list[str]:
        """An option's help as argparse wraps it, an exit code kept with its word (``4 frozen``,
        ``exit 0``: ``_glued``), as in an epilog."""
        return [line.replace("\u00a0", " ") for line in super()._split_lines(_glued(text), width)]

    def _format_usage(self, usage: Any, actions: Any, groups: Any, prefix: Any) -> str:
        """argparse's usage, unless a line of it is wider than 76 (a long program name puts every
        option under it): then the program on the first line and the options under it at indent 4."""
        text = super()._format_usage(usage, actions, groups, prefix)
        if usage is not None or all(len(line) <= _HELP_WIDTH for line in text.splitlines()):
            return text
        ordered = [a for a in actions if a.option_strings] + [a for a in actions if not a.option_strings]
        if hasattr(self, "_get_actions_usage_parts"):          # Python 3.13 and later
            parts = list(self._get_actions_usage_parts(ordered, groups))
        elif hasattr(self, "_format_actions_usage"):
            parts = re.findall(r"\(.*?\)+(?=\s|$)|\[.*?\]+(?=\s|$)|\S+", self._format_actions_usage(ordered, groups))
        else:
            return text
        lines, line = [f"{prefix or 'usage: '}{self._prog}"], "   "
        for part in parts:
            if len(line) + 1 + len(part) > _HELP_WIDTH and line.strip():
                lines.append(line)
                line = "   "
            line += " " + part
        lines.append(line)
        return "\n".join(lines) + "\n\n"


def wrapped(environ: Optional[Mapping[str, str]] = None) -> bool:
    """Run by the dfr wrapper (DFR_WRAPPER=1)."""
    return (os.environ if environ is None else environ).get(WRAPPER_ENV) == "1"


def prog() -> str:
    """``dfr`` under the wrapper (``dfr --config NAME`` in a rehearsal's context: batch D, D12),
    else the program's own name."""
    return runnable.shown("dfr") if wrapped() else PROG


def _usage() -> str:
    return "dfr [COMMAND] [options]" if wrapped() else f"{PROG} [CONFIG.yaml] [COMMAND] [options]"


def _entries(rows: Sequence[tuple[str, str]], *, indent: int = 2, column: Optional[int] = None,
             gap: int = 2) -> list[str]:
    """``  name   help``, the help wrapped at 76 under itself (each paragraph of it on a line of its
    own); a name that leaves less than ``gap`` spaces before the column gets a line of its own."""
    column = column if column is not None else indent + max(len(name) for name, _ in rows) + 3
    lines: list[str] = []
    for name, text in rows:
        body = [part for paragraph in text.split("\n")
                for part in textwrap.wrap(paragraph, width=_HELP_WIDTH - column, break_long_words=False,
                                          break_on_hyphens=False)]
        if indent + len(name) + gap > column:
            lines.append(" " * indent + name)
            lines += [" " * column + part for part in body]
            continue
        lines.append(" " * indent + name.ljust(column - indent) + body[0])
        lines += [" " * column + part for part in body[1:]]
    return lines


def _leaf_help(path: tuple[str, ...]) -> str:
    return surface.find(path).help


def root_help() -> str:
    """dfr --help (S26): the read-only commands, the changes of a normal day, where the others are."""
    lines = [f"usage: {_usage()}", ""]
    if not wrapped():
        lines += ["On the replicator host, dfr runs these with the service's configuration.",
                  "Elsewhere the configuration file comes first:",
                  f"  {PROG} prod.yaml status",
                  f"Without it, the file named by ${commands.CONFIG_ENV} is used.", ""]
    alone = "dfr alone" if wrapped() else f"{PROG} alone"
    lines += [*textwrap.wrap(f"{alone} says what to do next on this host, and changes nothing.", width=_HELP_WIDTH),
              "", "These only read, and change nothing:",
              *_entries([(name, _leaf_help((name,))) for name in READ_ONLY_HELP], column=13), "",
              "This reads by default, and does not enforce it:",
              *_entries([(name, _leaf_help((name,))) for name in SHELL_HELP], column=13), "",
              *textwrap.wrap("These change something. Each shows what it changes and asks for a word; scripts give "
                             "--yes:", width=70),
              *_entries([(name, _leaf_help((name,))) for name in CHANGE_HELP], column=13), "",
              # What is behind the pointer: the setup steps a new host starts with (HELP-3).
              "Setup (configure, init, verify, teardown) and the runbook's commands:", "    dfr admin --help",
              # The guides the screens cite, installed next to the runbook (install.sh).
              "", f"Guides and runbook, on the host: {DOCS}",
              # The root's own options, then the common ones, last (other4, other27; STYLE rules 42, 43).
              "", "options:", *_entries([*([CONFIG_OPTION] if wrapped() else []), *ROOT_OPTIONS],
                                        column=_OPTION_COLUMN),
              "", f"{COMMON_TITLE}:", *_entries(COMMON_ROWS, column=_OPTION_COLUMN)]
    return "\n".join(lines) + "\n"


# dfr --help's options (other4 and other27 of the 2026-12-09 CLI benchmark): the root's own, then
# the common options as every command's help lists them (_add_common_options).
VERSION_HELP = "Name the build: version and commit; with --verbose, also its parts, for a bug report."
# The wrapper's (deploy/dfr), its first word only: listed in dfr --help (the review of batch D, D-UX-5).
CONFIG_OPTION = ("--config NAME", "First word only: a rehearsal's file, /etc/dsql-fallback-replicator/NAME.yaml, "
                 "in place of the service's (runbook, Rehearsal before the cut over).")
ROOT_OPTIONS: tuple[tuple[str, str], ...] = (
    ("--version", VERSION_HELP),
    ("--verbose, -v", "With no command: also what it read."),
    ("--json", f"With no command: {JSON_HELP[0].lower()}{JSON_HELP[1:]}"))
COMMON_ROWS: tuple[tuple[str, str], ...] = (
    ("-h, --help", "Show this help."), ("--debug", DEBUG_HELP), ("--no-color", NO_COLOR_HELP),
    ("--set KEY=VALUE", SET_HELP))
_OPTION_COLUMN = 21


# The form of a leaf that takes --set in only one of its forms (surface.takes_set).
_SET_FORMS = {("rollback",): "rollback --dry-run"}


def _series(items: Sequence[str], last: str) -> str:
    """``a``, ``a or b``, ``a, b or c``; a ``last`` of ``, and`` keeps its comma."""
    if len(items) < 2:
        return "".join(items)
    glue = f"{last} " if last.startswith(",") else f" {last} "
    return f"{', '.join(items[:-1])}{glue}{items[-1]}"


def set_sentence() -> str:
    """The admin help's sentence on --set, from the registry (``surface.Leaf.takes_set``): the
    commands that only read, but those that refuse it (logs, config, setup), and the others that
    take it (run, rollback's dry run). It said "those that only read, and rollback --dry-run",
    which logs, config and setup refuse, and it left run out (the review of the safety batch, R1
    and W5)."""
    refused = [" ".join(leaf.path) for leaf in surface.LEAVES
               if leaf.path and leaf.cls == "read-only" and not leaf.takes_set]
    others = sorted((leaf for leaf in surface.LEAVES if leaf.cls != "read-only" and leaf.takes_set),
                    key=lambda leaf: leaf.cls != "machine")
    readers = f"Those that only read (not {_series(refused, 'or')})" if refused else "Those that only read"
    takers = [readers, *(_SET_FORMS.get(leaf.path, " ".join(leaf.path)) for leaf in others)]
    return (f"{_series(takers, ', and' if len(takers) > 2 else 'and')} also take --set KEY=VALUE, for that "
            "command only: dfr config set changes a value for the service.")


def admin_help() -> str:
    """dfr admin --help (S26): the setup and maintenance commands as typed, the runbook's groups,
    the machine's commands, the marks, the options of every command and the exit codes."""
    setup = [(name, _ADMIN_HELP.get(path) or _leaf_help(path)) for name, path in SETUP_HELP]
    runbook = [(f"dfr admin {group}", help_text) for group, (help_text, _) in commands.ADMIN_GROUPS.items()]
    machine = [("dfr setup [FORM]", _leaf_help(("setup",))), ("dfr run", f"{_leaf_help(('run',))}\n{_RUN_EXIT}")]
    lines = [f"usage: {'dfr' if wrapped() else PROG + ' [CONFIG.yaml]'} admin GROUP [ACTION] [options]", "",
             "Setup and maintenance (each asks before it changes anything):",
             *_entries(setup, column=_COLUMN, gap=1), "",
             "Runbook (when dfr status or the runbook says so):", *_entries(runbook, column=_COLUMN, gap=1), "",
             "For scripts and the admin shell:", *_entries(machine, column=_COLUMN, gap=1), "",
             _LEGEND,
             # --set holds for one command (surface.takes_set): the ones that only read, and the
             # rollback's rehearsal; a change refuses it (the benchmark review of 2026-12-09, 11).
             *textwrap.wrap(f"Every command takes --debug, --no-color and -h. {set_sentence()}", width=_PROSE_WIDTH),
             # Every write previews with exit 2 (surface.Leaf.previewed_exit): teardown and the
             # older admin previews exited 0 (S5), which SSM shows as Success (the benchmark review
             # of 2026-12-09, rank 10).
             *textwrap.wrap("Without a terminal a change only previews, unless --yes is given: exit 2, nothing "
                            "changed. A word not typed at its question: exit 0.", width=_PROSE_WIDTH),
             "", _EXIT_CODES]
    return "\n".join(lines) + "\n"


class _Parser(argparse.ArgumentParser):
    """argparse with these changes, inherited by every subcommand parser.

    No abbreviated options: argparse would take ``rollback --a`` as ``--apply`` and
    ``admin dlq purge --a --y`` as ``--all --yes``. A typo must fail, not pick the one option
    that starts the same way.

    A YAML file that argparse could not place (``status prod.yaml``: "unrecognized arguments")
    gets a hint: put it first, or, when a file was already given (the `dfr` wrapper ends in one),
    give only one. Advice to put it first would be wrong then, since one already is.

    An unknown command gets one offer, never run (STYLE rule 23; the benchmark review of
    2026-12-09, item 13): ``error: unknown command stat``, the other close words in ``why:`` (``also close: start
    (changes something; it asks first)``) and ``next: did you mean:`` with ``dfr status``. The
    offer is ``surface.closest``'s: an exact word first (an admin action by its last word, ``dfr
    unfreeze``, offered through its ``--help`` when it changes something; a word in two groups,
    ``reset``, names both), then a word the typed one begins, then a command that only reads, then
    the closest; an old name's offer is its new form (``tabels``: ``dfr status --tables``), an
    intent its command (``dryrun``: ``dfr rollback --dry-run``); with none close, ``dfr --help``.
    Under admin, a top-level word is "not under admin" with its own command (``dfr admin init``:
    ``dfr init``), an action without its group gets its group; a mistyped group or action, a
    mistyped action under a noun that lists, keeps the usage error with the offer as its next. A
    bare group (``dfr admin``, ``dfr admin state``) lists its actions in why:. Exit 2.

    A mistyped option keeps the usage error and names the option in why: (``a similar option
    exists: --dry-run``: ``_`` read as ``-``, then difflib over the options the command lists);
    never a command line rebuilt. ``--set`` where the command refuses it is ``set_refusal``'s
    error, not a usage error (exit 2).

    Any other usage error is the house form (HELP-1, the 2026-12-07 output review): the usage line
    of the command the words reached (``dfr configure``'s, not the root's), argparse's message after
    ``error:``, and ``next: see its options:`` with ``<its words> --help``. Exit 2; status's exit 3
    (F97).

    ``custom_help``: the root's and admin's help, written out instead of argparse's. Each help is
    at most 76 columns wide (``_Formatter``)."""

    given_config: Optional[str] = None     # what split_config() found; build_parser() sets it
    # The words argparse parses and the root parser: the usage error's command (build_parser).
    typed: tuple[str, ...] = ()
    root: Optional[argparse.ArgumentParser] = None
    # The words are a status command: a usage error is "status unavailable" (3), never a verdict
    # code, and says where the options are (F97). build_parser() sets it.
    status_usage = False
    is_root = False
    custom_help: Optional[str] = None
    bare: Optional[argparse.ArgumentParser] = None     # the hidden listing action of a bare noun
    bare_says = ""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("allow_abbrev", False)
        kwargs.setdefault("formatter_class", _Formatter)
        # -h and --help are the common group's (_add_common_options), listed last (other27).
        kwargs.setdefault("add_help", False)
        super().__init__(*args, **kwargs)

    def format_help(self) -> str:
        """argparse's help with the ``common options:`` group last of the groups (other27 of the
        2026-12-09 CLI benchmark, STYLE rule 43): the command's own options first, whatever the
        order the groups were made in (``config``'s actions come after it); the epilog, the exit
        codes and the examples, after it."""
        if self.custom_help is not None:
            return self.custom_help
        groups = self._action_groups
        self._action_groups = [*(g for g in groups if g.title != COMMON_TITLE),
                               *(g for g in groups if g.title == COMMON_TITLE)]
        try:
            text = super().format_help()
        finally:
            self._action_groups = groups
        if self.bare is None:
            return text
        # A noun that lists when given alone (dfr config, dfr admin dlq, S18, S21): its help also
        # says how, since the listing's action is hidden; before the common options.
        formatter = self.bare._get_formatter()
        formatter.start_section(f"alone, or with these, it {self.bare_says}")
        formatter.add_arguments([action for action in self.bare._actions if action.help is not argparse.SUPPRESS
                                 and not set(action.option_strings) & _COMMON_OPTIONS])
        formatter.end_section()
        bare = formatter.format_help()
        head, found, tail = text.partition(f"\n\n{COMMON_TITLE}:\n")
        if not found:
            return text + "\n" + bare
        return f"{head}\n\n{bare}\n{COMMON_TITLE}:\n{tail}"

    def error(self, message: str) -> NoReturn:
        if set_values(self.typed) and not surface.set_taken(self._reached()[1]):
            self._set_refused()       # dfr init --set K=V, dfr admin state --set K=V unfreeze
        choice = _CHOICE.match(message)
        if choice and not _YAML_WORD.search(message):
            if self.is_root:
                self._unknown_command(choice["word"])
            self._unknown_below(choice["word"], message)
        if ("unrecognized arguments" in message or "invalid choice" in message) and _YAML_WORD.search(message):
            self._yaml_misplaced(message)        # returns only when an option is among the words
            if self.given_config is None:
                message += f"\nput the configuration file first: {PROG} prod.yaml status"
            else:
                message += f"\na configuration file was already given ({self.given_config}); give only one"
        bare = _BARE_GROUP.fullmatch(message)
        if bare:
            self._bare_group()
        if "unrecognized arguments" in message:
            self._unrecognized(message)
        self._usage_error(message)

    def _yaml_misplaced(self, message: str) -> None:
        """A YAML word argparse could not place (``status prod.yaml``, ``c.yaml status other.yaml``):
        what to do is next:'s, on the default screen (the 2026-12-18 skeleton prints no why:), with
        the command to run: the file first (``<program> prod.yaml status``, the program's own form,
        since only it takes a file), or, when a file was already given (the wrapper ends in one),
        the command without the second. Returns, for the usage error with the hint in why:, when
        an option is among the words argparse could not place (``status --wat prod.yaml``: the
        similar option's case; ``--config``: ``_config_first``'s)."""
        choice = _CHOICE.match(message)
        words = [choice["word"]] if choice else message.partition("unrecognized arguments: ")[2].split()
        if not words or any(word.startswith("-") for word in words):
            return
        yaml = next((word for word in words if _YAML_WORD.search(word)), None)
        if yaml is None or yaml not in self.typed:
            return
        rest = list(self.typed)
        rest.remove(yaml)
        what = message.partition("\n")[0]
        if self.given_config is None:
            self._usage_error(what, why="the configuration file goes first, before the command",
                              note="put the configuration file first",
                              commands=(Command(" ".join([PROG, quote(yaml), *(quote(word) for word in rest)])),))
        self._usage_error(what, why=f"a configuration file was already given ({self.given_config}); give only one",
                          note="give only one configuration file",
                          commands=(suggested(*rest, config=self.given_config),))

    def _offered(self, what: str, match: surface.Match) -> NoReturn:
        """The offer's error, without a usage line (a word misplaced, not an option): exit 2."""
        why, note, offered = offer_parts(match, config=self.given_config)
        err = ReplicatorError(what, why="\n".join(why) or None, action=note, commands=offered)
        sys.stderr.write(format_error(err, color=_typed_color(self), verbose=_typed_verbose(self)) + "\n")
        self.exit(int(ExitCode.CONFIG_ERROR))

    def _unknown_command(self, word: str) -> NoReturn:
        match = surface.closest(word, surface.OFFERS)
        if match is not None:
            self._offered(f"unknown command {word}", match)
        err = ReplicatorError(f"unknown command {word}", action="see the commands",
                              commands=(suggested("--help", config=self.given_config),))
        sys.stderr.write(format_error(err, color=_typed_color(self), verbose=_typed_verbose(self)) + "\n")
        self.exit(int(ExitCode.CONFIG_ERROR))

    def _unknown_below(self, word: str, message: str) -> None:
        """A group or an action that is none (``dfr admin init``, ``dfr admin unfreeze``, ``dfr admin
        state rest``). Returns when it has nothing to offer: the usage error follows."""
        _, path, _ = self._reached()
        if path == ["admin"]:
            top = surface.closest(word, [offer for offer in surface.OFFERS if not offer.intent
                                         and offer.words[:1] != ("admin",)])
            if top is not None and top.exact:
                self._offered(f"{word} is not under admin", top)
            match = surface.closest(word, surface.ADMIN_OFFERS)
            if match is not None and match.exact:
                self._offered(f"unknown command admin {word}", match)
        else:
            match = surface.closest(word, surface.action_offers(tuple(path)))
        if match is not None:
            self._usage_error(message, match=match)

    def _bare_group(self) -> NoReturn:
        """``dfr admin``, ``dfr admin state``: its groups or actions in why:, one a line, and its help."""
        _, path, _ = self._reached()
        if path == ["admin"]:
            entries = [(group, help_text) for group, (help_text, _) in commands.ADMIN_GROUPS.items()]
            what, note = "admin needs a group", "see what each does"
        else:
            entries = list(commands.ADMIN_GROUPS[path[1]][1].items()) if path[:1] == ["admin"] else []
            what, note = f"{' '.join(path)} needs an action", "see how to run each"
        why = "\n".join(f"{name}: {_fragment(text)}" for name, text in entries) or None
        self._usage_error(what, why=why, note=note)

    def _unrecognized(self, message: str) -> None:
        """A mistyped option: the option in why: (``a similar option exists: --dry-run``), the
        usage error otherwise unchanged; at the root an intent's option (``dfr --dry-run``) gets the
        intent's offer; a mistyped action under a noun that lists (``dfr admin dlq replya``) the
        action's. Returns when there is nothing to say: the usage error follows."""
        parser, path, deepest = self._reached()
        words = message.partition("unrecognized arguments: ")[2].split()
        if any(word == "--config" or word.startswith("--config=") for word in words):
            self._config_first()
        first = words[0] if words else ""
        if first.startswith("-") and first.strip("-"):
            option = similar_option(first, deepest)
            if option is not None:
                said, _, rest = message.partition("\n")
                why = "\n".join(part for part in (f"a similar option exists: {option}", rest) if part)
                self._usage_error(said, why=why)
            if not path:
                match = surface.closest(first.split("=", 1)[0].lstrip("-"), surface.INTENTS)
                if match is not None and match.exact:
                    self._usage_error(message, match=match)
        elif first and tuple(path) in surface.BARE_NOUNS:
            match = surface.closest(first, surface.action_offers(tuple(path)))
            if match is not None:
                self._usage_error(message, match=match)

    def _config_first(self) -> NoReturn:
        """``dfr status --config rehearsal``: the wrapper takes ``--config NAME`` as its first word
        only (the review of batch D, D-UX-5). The command with it first under next:; the
        program's own form (off the wrapper) names the file first, as it takes one."""
        from ..exit_codes import StatusExitCode

        name, rest, words = "NAME", [], iter(self.typed)
        for word in words:
            if word == "--config":
                name = next(words, "NAME")
            elif word.startswith("--config="):
                name = word.partition("=")[2] or "NAME"
            else:
                rest.append(word)
        if wrapped():
            err = ReplicatorError("--config NAME goes first, before any other word",
                                  why=f"it names the file, {runnable.CONTEXT_DIR}/NAME.yaml, for the whole command",
                                  action="put it first", commands=(dfr("--config", name, *rest),))
        else:
            # Line 1 within 76 cells with its lead (error: …); the why says the rest.
            err = ReplicatorError("--config NAME is the wrapper's word; the program takes the file first",
                                  why="the dfr wrapper takes --config NAME as its first word; the program takes "
                                  "the file itself, first",
                                  action="name the file first",
                                  commands=(suggested(*rest, config=f"{runnable.CONTEXT_DIR}/{name}.yaml"),))
        sys.stderr.write(format_error(err, color=_typed_color(self), verbose=_typed_verbose(self)) + "\n")
        self.exit(int(StatusExitCode.UNAVAILABLE if self.status_usage else ExitCode.CONFIG_ERROR))

    def _set_refused(self) -> NoReturn:
        """``--set`` given to a command that refuses it (``dfr init --set ...``): set_refusal's error."""
        _, path, _ = self._reached()
        err = set_refusal(path, set_values(self.typed))
        sys.stderr.write(format_error(err, color=_typed_color(self), verbose=_typed_verbose(self), mask=redact) + "\n")
        self.exit(int(err.exit_code))

    def time_refused(self, refused: timeinput.TimeRefused, value: str) -> NoReturn:
        """A time ``_time_option`` refused (``--to "2026-12-03 04:59" has no timezone``): the error
        without a usage line, since the option was found and its value is the one fault, exit 2.
        With no timezone its next: is the same command, the time in UTC, without ``--yes`` (STYLE
        rule 38; the benchmark review of 2026-12-09, other11: it said "add Z or +09:00")."""
        err: ReplicatorError = refused
        words = (_in_utc_words(self.typed, refused.option, value, refused.suggestion)
                 if refused.suggestion is not None else None)
        if words is not None:
            err = ConfigError(refused.what, action=timeinput.SAME_IN_UTC,
                              commands=(suggested(*words, config=self.given_config),))
        sys.stderr.write(format_error(err, color=_typed_color(self), verbose=_typed_verbose(self)) + "\n")
        self.exit(int(err.exit_code))

    def _reached(self) -> tuple[argparse.ArgumentParser, list[str], argparse.ArgumentParser]:
        """The parser of the command the words reached, and its words (``config``, ``admin dlq``):
        a hidden listing action (``config view``) is its noun's; and the parser that parsed them
        last (the hidden action's, whose options a typo is matched with)."""
        parser: argparse.ArgumentParser = self.root or self
        path: list[str] = []
        parsers = [parser]
        words = iter(self.typed)
        for word in words:
            if word == "--set":
                next(words, None)
                continue
            if word.startswith("-"):
                continue
            sub = next((a for a in parser._actions if isinstance(a, argparse._SubParsersAction)), None)
            if sub is None or word not in sub.choices:
                break
            parser = sub.choices[word]
            path.append(word)
            parsers.append(parser)
        deepest = parsers[-1]
        if len(path) > 1 and surface.BARE_NOUNS.get(tuple(path[:-1])) == path[-1]:
            path.pop()
            parsers.pop()
        return parsers[-1], path, deepest

    def _usage_error(self, message: str, *, why: Optional[str] = None, note: Optional[str] = None,
                     match: Optional[surface.Match] = None, commands: Sequence[Command] = ()) -> NoReturn:
        """``dfr configure --bogus``: the usage of the command reached, the error and ``next: dfr
        configure --help``; exit 2, and 3 for status, so that a monitor reading status's exit code
        never takes a typo for a verdict. ``why``: in place of argparse's; ``note``: next's note
        over the help; ``match``: the offer for a mistyped group or action, as next; ``commands``:
        next's commands in place of the help (a misplaced file's)."""
        from ..exit_codes import StatusExitCode

        parser, path, _ = self._reached()
        what, _, said = message.partition("\n")
        # argparse's list of choices goes in why: wrapped at hang 0 after the verdict it left
        # "'clone', 'stream', …)" at column 0, like a line of its own (the review of K1, HELP-1).
        choices = re.fullmatch(r"(.*?) \(choose from (.*)\)", what)
        if choices:
            what, said = choices[1], "\n".join(part for part in (f"choose from {choices[2]}", said) if part)
        offered = tuple(commands) or (dfr(*path, "--help"),)    # HELP-1's form; an offer below is prog()'s
        action = note or "see its options"
        why = why or said or None
        if match is not None:
            lines, action, offered = offer_parts(match, config=self.given_config, where=False)
            why = "\n".join([*([why] if why else []), *lines]) or None
        err = ReplicatorError(what, why=why, action=action, commands=offered)
        shown = format_error(err, color=_typed_color(self), verbose=_typed_verbose(self))
        sys.stderr.write(parser.format_usage() + shown + "\n")
        self.exit(int(StatusExitCode.UNAVAILABLE if self.status_usage else ExitCode.CONFIG_ERROR))


# argparse's error for a word that is no subcommand: the root's COMMAND, admin's GROUP, an ACTION.
_CHOICE = re.compile(r"argument (?:COMMAND|GROUP|ACTION): invalid choice: '(?P<word>[^']*)'")
# A group typed alone: argparse's "required" error for its group or action.
_BARE_GROUP = re.compile(r"the following arguments are required: (?:GROUP|ACTION)")


def suggested(*words: str, config: Optional[str] = None) -> Command:
    """A command offered (never run): ``dfr`` and its words under the wrapper; off the host the
    program's own name (``prog()``), after the configuration file when one was typed, so that it
    runs as printed where it is read."""
    if wrapped():
        return dfr(*words)
    return Command(" ".join([PROG, *([quote(config)] if config else []), *(quote(word) for word in words)]))


def _fragment(text: str) -> str:
    """A one-line help as a note's fragment (STYLE rule 2): lower case first and no full stop
    (``Lift the rollback freeze.``: ``lift the rollback freeze``); an acronym first stays."""
    text = text.strip().removesuffix(".")
    first = text.split(" ", 1)[0]
    if first[:1].isupper() and not first[1:2].isupper():
        text = first[0].lower() + text[1:]
    return text


def offer_parts(match: surface.Match, *, config: Optional[str] = None,
                where: bool = True) -> tuple[list[str], str, tuple[Command, ...]]:
    """An offer's why: lines, next's note and its one command.

    why: says where an admin action is (``unfreeze is under admin state: lift the rollback
    freeze``; a word of two groups names both, one a line), an intent's other command (``also:
    dfr run --dry-run reads real CDC records and writes nothing``) and the other close words, each
    that changes something said so. next: has exactly one command: the offer, its ``--help`` for a
    destructive one or one that needs a value (``see what it changes before you run it``), and
    for a word of two groups ``dfr admin --help``. A pick that changes something says so.

    A word that is no exact match is said as the closest (``the closest word is unfreeze, which is
    under admin state: …``): ``dfr freeze`` read as a fact about the opposite action (the review
    of the safety batch, W7). The intent's other command is built as the offer is, after the file
    typed (W12)."""
    offers = match.offers
    first = offers[0]
    why: list[str] = []
    if where and first.words[:1] == ("admin",) and len(first.words) > 1:
        named = match.word if match.exact else f"the closest word is {match.word}, which"
        if len(offers) > 1:
            from .output import count

            why.append(f"{named} is an action of {count(len(offers), 'admin group')}:")
            why += [f"{' '.join(offer.words)}: {_fragment(offer.help)}" for offer in offers]
        else:
            group = " ".join(first.words[:-1])
            named = first.words[-1] if match.exact else f"the closest word is {first.words[-1]}, which"
            why.append(f"{named} is under {group}: {_fragment(first.help)}")
    for also in dict.fromkeys((offer.also, offer.also_says) for offer in offers if offer.also):
        why.append(f"also: {suggested(*also[0], config=config).text} {also[1]}")
    if match.others:
        one = len(match.others) == 1
        tags = {True: " (changes something; it asks first)" if one else " (changes something)", False: ""}
        why.append("also close: " + ", ".join(f"{offer.label}{tags[offer.changes]}" for offer in match.others))
    if len(offers) > 1:
        return why, "see the runbook's commands before you run one", (suggested("admin", "--help", config=config),)
    if first.via_help:
        note = "see what it changes before you run it" if first.changes else "see how to run it"
    else:
        note = ("did you mean (it changes something; it asks first)" if _asks_first(first) else
                "did you mean (it changes something)") if first.changes else "did you mean"
    return why, note, (suggested(*first.offered, config=config),)


def _asks_first(offer: surface.Offer) -> bool:
    """Whether the command offered asks before it changes anything in a terminal: its leaf has a
    word (``Leaf.word``; verify and shell --write ask nothing since the 2026-12-18 redesign), or it
    is rollback, which asks its own words."""
    try:
        leaf = surface.find(offer.words)
    except KeyError:
        return offer.changes
    return leaf.word is not None or leaf.path == ("rollback",)


def similar_option(typed: str, parser: argparse.ArgumentParser) -> Optional[str]:
    """The option ``parser`` lists that ``typed`` is a typo of, or None: ``_`` read as ``-``
    (``--dry_run``), then difflib over the names of its long options (``--dryrun``, ``--verb``).
    Its hidden options never (S26), nor one a word too short is close to (``--a``). Named, never
    taken: allow_abbrev stays False."""
    name = surface.normal(typed.split("=", 1)[0])
    listed = [option for action in parser._actions if action.help is not argparse.SUPPRESS
              for option in action.option_strings if option.startswith("--")]
    if name in listed:
        return name
    close = difflib.get_close_matches(name.lstrip("-"), [option[2:] for option in listed], n=1, cutoff=surface.CLOSE)
    return f"--{close[0]}" if close and name.startswith("--") else None


def set_values(words: Sequence[str]) -> list[str]:
    """The values of every ``--set`` among ``words`` (``--set K=V`` and ``--set=K=V``)."""
    found: list[str] = []
    items = iter(words)
    for word in items:
        if word == "--set":
            value = next(items, None)
            if value is not None:
                found.append(value)
        elif word.startswith("--set="):
            found.append(word.partition("=")[2])
    return found


# The commands that take no --set at all, and why: it is only left out. The files' own commands
# work on the files as the service reads them (_no_overrides' words in commands.py); stop and
# teardown are no such commands, so each says its own (the review of the safety batch, W6).
_FILES = "this command works on the configuration files as the service reads them, without overrides"
_LEFT_OUT = {
    ("configure",): _FILES,
    ("config",): _FILES,
    ("config", "set-password"): _FILES,
    ("logs",): "logs reads the service's journal as the service writes it",
    ("stop",): "stop acts on the service's unit, which runs without it",
    ("teardown",): "teardown takes down what the configuration names, read without overrides",
}
_ASSIGNMENT = re.compile(r"[A-Za-z_][\w.-]*=.*")


def _offered(values: Sequence[str]) -> tuple[list[str], Optional[str]]:
    """The values ``dfr config set`` takes as they are (``config.write.parse_assignments``): a
    ``KEY=VALUE`` of a key it knows (not a section, not a list, which takes ``+=``); never one
    that hides a secret, nor ``KEY=`` (config set takes the key out; --set gave it an empty
    value). With them, why the first one it refuses is left out (``a is not a configuration
    key``): an offer that the command it names refuses was no offer (the review of the safety
    batch, W9)."""
    from ..config.write import parse_assignments

    offered: list[str] = []
    refused: Optional[str] = None
    for value in values:
        if not _ASSIGNMENT.fullmatch(value) or redact(value) != value:
            continue
        try:
            [edit] = parse_assignments([value])
        except ConfigError as exc:
            refused = refused or exc.what
            continue
        if edit.op == "set":
            offered.append(value)
    return offered, refused


def set_refusal(path: Sequence[str], values: Sequence[str], *, form: str = "") -> ConfigError:
    """``--set`` on a command that refuses it (``surface.takes_set``; the benchmark review of
    2026-12-09, item 11): ``--set does not apply to <command>``, ``form`` after its words for
    rollback's (``--apply``, ``--verify``, ``in a terminal``). A change runs with the service's
    configuration, so a value for one command could pass what the service's keeps shut (rollback's
    lag threshold): next: is ``dfr config set`` with the values (shown, asked, undoable); for
    rollback why: also names --force and its word, and the dry run that takes --set. The files'
    own commands, logs, stop and teardown only leave it out, each saying why (``_LEFT_OUT``). A
    value is offered back only as config set takes it (``_offered``): never one that hides a
    secret, nor one of a key config set does not know."""
    path = tuple(path)
    what = f"--set does not apply to {' '.join([*path, *([form] if form else [])])}"
    if path in _LEFT_OUT:
        return ConfigError(what, action=f"leave it out: {_LEFT_OUT[path]}")
    if path == ("config", "set"):
        return ConfigError(what, why="config set writes the values it is given, for the service",
                           action="leave --set out: give each KEY=VALUE as a word of its own")
    if path == ("setup",):
        why = ["setup prints its scripts from the configuration the service runs with; the admin shell gets the "
               "script from the host again, without it"]
        changes = "change {them} for the service (shown, asked, undoable)"
    elif path == ("rollback",):
        why = [("in a terminal, rollback asks, then rolls back" if form == "in a terminal" else "a rollback runs")
               + " with the configuration the service runs with",
               "a check that fails is accepted with --force (in a terminal, by typing force), and recorded",
               "rollback --dry-run takes it without --verify, to rehearse with the value"]
        changes = "change {them} for the service (shown, asked, undoable)"
    else:
        why = ["this command acts with the configuration the service runs with"]
        changes = "change {them} for the service (shown, asked, undoable)"
    assignments, refused = _offered(values)
    if not assignments:
        return ConfigError(what, why="\n".join([*why, *([refused] if refused else []),
                                                "config set KEY=VALUE changes a value for the service"]),
                           action="leave it out")
    them = "it" if len(assignments) == 1 else "them"
    return ConfigError(what, why="\n".join([*why, *([refused] if refused else [])]), action=changes.format(them=them),
                       commands=(dfr("config", "set", *assignments),))


# The wrapper's word for a sudo that would not run the program (batch D, D28, other14): dfr or
# root, whom it was to run as. deploy/dfr runs the program as the caller then, with no activity
# line (DFR_ACTIVITY=off), to say so here instead of a refusal that reads as the service's.
SUDO_REFUSED_ENV = "DFR_SUDO_REFUSED"
# The commands whose exit 3 is "cannot tell" (status, check, dfr alone): a refused sudo is one.
_CANNOT_TELL = frozenset({"status", "check", None})


def sudo_refused(args: argparse.Namespace, whom: str) -> ReplicatorError:
    """``sudo_refused`` (runbook, Access and sudo): the account, whom sudo would not run the
    program as, and the way on. Exit 3 where 3 is "cannot tell", else 2."""
    import getpass

    try:
        user = getpass.getuser()
    except (KeyError, OSError):          # no name for the uid: its number
        user = str(os.getuid())
    as_whom = "root" if whom == "root" else "dfr, the service user"
    return ReplicatorError(
        f"sudo does not let {user} run commands as {as_whom}",
        why="dfr runs each command through sudo, as dfr or as root, with the service's files named "
            "(SETENV); sudo -n -l said no, or wanted a password with no terminal to ask in",
        action="run it from an account with full sudo (SETENV), such as ssm-user in Session Manager; what "
               "such an account needs",
        commands=(dfr("help", "Access and sudo"),), kind="refused", code="sudo_refused",
        exit_code=ExitCode(3) if args.command in _CANNOT_TELL else ExitCode.CONFIG_ERROR)


def refused_set(args: argparse.Namespace, *, interactive: bool) -> Optional[ConfigError]:
    """The refusal of a --set typed before the command's words (``dfr --set K=V init``), which
    the root's and a group's parser take: None when the command takes it (``surface.takes_set``)."""
    if not args.overrides or _leaf(args) is None or surface.takes_set(args, interactive=interactive):
        return None
    path = surface.leaf_of(args).path
    form = ""
    if path == ("rollback",):
        form = ("--apply" if args.mode == "apply" else "--verify" if getattr(args, "verify", False)
                else "in a terminal")
    return set_refusal(path, args.overrides, form=form)


def _well_formed(values: Sequence[str]) -> bool:
    """Every value is ``KEY=VALUE`` (``layers.override_refusal``): a value refused when the
    configuration is read gets no note first that it holds (``dfr --set start``: the note, then
    ``error: --set value 'start' is not KEY=VALUE``; the review of the safety batch, W9). The
    command refuses it as before, with its own exit code."""
    from ..config.layers import override_refusal

    return all(override_refusal(value) is None for value in values)


def set_note(values: Sequence[str]) -> str:
    """What a read command says on stderr when it got ``--set`` (the alias notice's place, above
    its screen): the values hold for it alone."""
    from .output import WIDTH, prose_lines

    text = f"with {' '.join(f'--set {redact(value)}' for value in values)} (this command only; the service runs " \
           "without it)"
    return "\n".join(prose_lines(text, indent=0, hang=2, width=WIDTH))


def _typed_color(parser: argparse.ArgumentParser) -> bool:
    """Color for an error before the words are parsed: stderr's, and none when --no-color is among
    the words typed (``_Parser.typed``) or NO_COLOR is set (21-5): such an error has bold commands
    and painted labels too (R-A, R-D of the 2026-12-08 output batch)."""
    return color_enabled(sys.stderr, no_color="--no-color" in getattr(parser, "typed", ()))


def _typed_verbose(parser: argparse.ArgumentParser) -> bool:
    """The full rendering for an error before the words are parsed: --verbose (or -v) among the
    words typed. The default screen has no why: (the 2026-12-18 skeleton); a usage error is no
    command, so no record holds the rest (the other close words, the similar option, argparse's
    choices): --verbose prints it."""
    typed = getattr(parser, "typed", ())
    return "--verbose" in typed or "-v" in typed


class _Version(argparse.Action):
    """--version: ``version.text()``, read only when asked (it may run git in a checkout). With
    --verbose (or -v) among the root's options, before or after it, ``version.detail()``: the parts
    a bug report needs, from local files and programs only (other24 of the 2026-12-09 CLI
    benchmark). It exits at once either way, as it did."""

    def __init__(self, option_strings: Sequence[str], dest: str = argparse.SUPPRESS,
                 default: Any = argparse.SUPPRESS, help: Optional[str] = None) -> None:
        super().__init__(option_strings=option_strings, dest=dest, default=default, nargs=0, help=help)

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: Any,
                 option_string: Optional[str] = None) -> None:
        from .. import version

        verbose = _root_verbose(getattr(parser, "typed", ()))
        parser._print_message((version.detail() if verbose else version.text()) + "\n", sys.stdout)
        parser.exit()


def _root_verbose(words: Sequence[str]) -> bool:
    """``--verbose`` or ``-v`` among the root's options: the words before the command (a bare
    ``--set``'s value passed over), which ``--version`` reads (``dfr --version --verbose``)."""
    items = iter(words)
    for word in items:
        if word in ("--verbose", "-v"):
            return True
        if word == "--set":
            next(items, None)
        elif not word.startswith("-"):
            return False
    return False


class _Topic(argparse.Action):
    """The hidden ``--topic TOPIC``, which ``surface.rewrite`` makes of ``dfr help TOPIC`` when
    the word after ``help`` names no command (other35 and rank13-M of the 2026-12-09 CLI
    benchmark, STYLE rule 40): a section of the installed guides and runbook, a runbook letter or
    a code's rows (``topics.show``). Like ``--help`` and ``--version`` it reads and exits while the
    words are parsed: no activity line, nothing written; exit 0, or 2 with the error's form."""

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: Any,
                 option_string: Optional[str] = None) -> None:
        from . import topics

        try:
            topics.show(str(values), out=sys.stdout)
        except ReplicatorError as err:
            sys.stderr.write(format_error(err, color=_typed_color(parser), verbose=_typed_verbose(parser)) + "\n")
            parser.exit(int(err.exit_code))
        parser.exit()


class _Gone(argparse.Action):
    """An option taken out with no alias (``rollback --drill``, S44): typed, it is a usage error
    that names what replaced it; nothing runs. ``replaced_by``: the words of that command."""

    def __init__(self, option_strings: Sequence[str], dest: str = argparse.SUPPRESS, *,
                 what: str, replaced_by: tuple[str, ...], note: str, **kwargs: Any) -> None:
        super().__init__(option_strings=option_strings, dest=argparse.SUPPRESS, default=argparse.SUPPRESS,
                         nargs=0, help=argparse.SUPPRESS)
        self.what, self.replaced_by, self.note = what, replaced_by, note

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: Any,
                 option_string: Optional[str] = None) -> None:
        err = ReplicatorError(f"{self.what} is gone: {self.note} is dfr {' '.join(self.replaced_by)}",
                              action="run it so (it asks nothing)", commands=(dfr(*self.replaced_by),))
        sys.stderr.write(format_error(err, color=_typed_color(parser), verbose=_typed_verbose(parser)) + "\n")
        parser.exit(int(ExitCode.CONFIG_ERROR))


def _add_common_options(parser: argparse.ArgumentParser, *, top_level: bool,
                        set_dest: str = "sub_overrides", sets: bool = True) -> None:
    """Options accepted before or after the command name, and between its words.

    A subcommand parses into a fresh namespace that is copied over the parent's, so
    sub-level options default to SUPPRESS (never overwrite) and --set gets a destination
    per level (``_SET_DESTS``) that parse_args() merges.

    ``sets``: False for a command that refuses --set (``surface.set_taken``; the benchmark review
    of 2026-12-09, item 11): it neither takes nor lists it, and a --set typed after it is
    set_refusal's error. The root takes it whatever the command (main() refuses it there).

    They are the help's last group, ``common options:`` (``COMMON_TITLE``), one line each, after
    the command's own (other27 of the 2026-12-09 CLI benchmark, STYLE rule 43): ``-h`` is this
    group's (every parser has ``add_help=False``), worded "Show this help.".
    """
    suppress = argparse.SUPPRESS
    group = parser.add_argument_group(COMMON_TITLE)
    group.add_argument("-h", "--help", action="help", default=suppress, help="Show this help.")
    group.add_argument("--debug", action="store_true", default=False if top_level else suppress, help=DEBUG_HELP)
    group.add_argument("--no-color", dest="no_color", action="store_true", default=False if top_level else suppress,
                       help=NO_COLOR_HELP)
    if not sets:
        return
    group.add_argument("--set", dest="overrides" if top_level else set_dest, action="append", metavar="KEY=VALUE",
                       default=[] if top_level else suppress, help=SET_HELP)


def _json(parser: argparse.ArgumentParser, text: str = JSON_HELP) -> None:
    """--json, listed in each help that takes it (batch D, other4)."""
    parser.add_argument("--json", dest="as_json", action="store_true", help=text)


def _verbose(parser: argparse.ArgumentParser,
             text: str = "Also the passed checks, the facts and every detail.") -> None:
    """--verbose, and -v as status has had it: wherever --verbose is (qw18 of the 2026-12-09 CLI
    benchmark), so that a short form learned on one command works on the next."""
    parser.add_argument("--verbose", "-v", action="store_true", help=text)


def _yes(parser: argparse.ArgumentParser, text: str = "Go on without asking (for scripts).") -> None:
    parser.add_argument("--yes", action="store_true", help=text)


def build_parser(config: Optional[str] = None, *, status: bool = False,
                 words: Sequence[str] = ()) -> argparse.ArgumentParser:
    """``config``: the file split_config() took out, for the usage-error hint. ``status``: the
    words are a status command, whose usage errors exit 3 (``_Parser.status_usage``). ``words``:
    the words to parse, whose command a usage error names (``_Parser._reached``)."""
    # No CONFIG.yaml positional: one with nargs="?" ahead of the subcommands takes the first word
    # whatever it is (`admin` with DFR_CONFIG set), and an option before the command
    # (`prod.yaml --debug status`) ends its turn. parse_args() takes the file out instead.

    class Parser(_Parser):
        # Every subcommand parser is made from the root parser's class (argparse's parser_class
        # default), so whichever parser reports an error knows the file.
        given_config = config
        status_usage = status
        typed = tuple(words)

    sub_prog = "dfr" if wrapped() else f"{PROG} [CONFIG.yaml]"
    parser = Parser(prog=prog(), usage=_usage())
    parser.is_root = True
    Parser.root = parser
    parser.custom_help = root_help()
    parser.add_argument("--version", action=_Version, help=VERSION_HELP)
    _add_common_options(parser, top_level=True)
    # dfr alone's (S31, §4.4); with a command parse_args() refuses them: they go after it. Listed
    # in dfr --help (ROOT_OPTIONS), which is written out (custom_help).
    parser.add_argument("--verbose", "-v", dest="root_verbose", action="store_true", help=ROOT_OPTIONS[1][1])
    parser.add_argument("--json", dest="root_json", action="store_true", help=ROOT_OPTIONS[2][1])
    # dfr help TOPIC (surface.rewrite): hidden, as the words help and version are (S26).
    parser.add_argument(surface.TOPIC, action=_Topic, metavar="TOPIC", help=argparse.SUPPRESS)
    parser.set_defaults(handler=commands.cmd_next)

    sub = parser.add_subparsers(dest="command", metavar="COMMAND", required=False, title="commands", prog=sub_prog)
    for name, help_text in commands.DAILY_COMMANDS.items():
        cmd = sub.add_parser(name, help=help_text, description=help_text)
        _add_common_options(cmd, top_level=False, set_dest="group_overrides" if name == "config" else "sub_overrides",
                            sets=surface.set_taken((name,)))
        _COMMAND_ARGUMENTS[name](cmd, f"{sub_prog} {name}")

    admin = sub.add_parser("admin", help="Runbook commands: dfr admin --help.",
                           description="Runbook commands. Use when dfr status or the runbook tells you to.")
    admin.custom_help = admin_help()  # type: ignore[attr-defined]
    _add_common_options(admin, top_level=False, set_dest="admin_overrides", sets=surface.set_taken(("admin",)))
    groups = admin.add_subparsers(dest="admin_group", metavar="GROUP", required=True, title="groups",
                                  prog=f"{sub_prog} admin")
    for group, (help_text, actions) in commands.ADMIN_GROUPS.items():
        grp = groups.add_parser(group, help=help_text, description=help_text)
        if not actions:
            _add_common_options(grp, top_level=False, sets=surface.set_taken(("admin", group)))
            _resync_arguments(grp)
            continue
        _add_common_options(grp, top_level=False, set_dest="group_overrides", sets=surface.set_taken(("admin", group)))
        acts = grp.add_subparsers(dest="admin_action", metavar="ACTION", required=True, title="actions")
        hidden = surface.BARE_NOUNS.get(("admin", group))
        if hidden:      # the noun alone's listing: no help, so it is listed nowhere (S21)
            act = acts.add_parser(hidden, description=help_text)
            _add_common_options(act, top_level=False, sets=surface.find(("admin", group)).takes_set)
            _ADMIN_ARGUMENTS[group](act, hidden)
            grp.bare, grp.bare_says = act, "lists them"  # type: ignore[attr-defined]
        for action, action_help in actions.items():
            act = acts.add_parser(action, help=action_help, description=action_help)
            _add_common_options(act, top_level=False, sets=surface.find(("admin", group, action)).takes_set)
            _ADMIN_ARGUMENTS[group](act, action)
    return parser


# --------------------------------------------------------------------------- each command's options


def _status_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    cmd.add_argument("--verbose", "-v", action="store_true",
                     help="Every reason, and per-shard and per-table detail (--tables: every table).")
    _json(cmd)
    cmd.add_argument("--watch", nargs="?", type=_positive_seconds, const=5.0, default=None, metavar="SECONDS",
                     help="Refresh every SECONDS (default 5) until Ctrl-C.")
    # D13 of batch B: ends by itself, at READY (or FROZEN), or at --timeout.
    cmd.add_argument("--wait", action="store_true",
                     help="Wait until every table is compared (READY: they match; DEGRADED: one differs) or "
                     "FROZEN, then show it once; at once when replication is off or not started; it does not judge the application's writes (dfr rollback does).")
    cmd.add_argument("--timeout", type=_between(10, 24 * 3600, "10s to 24h"), default=None, metavar="TIME",
                     help="With --wait: how long at most (30s, 10m, 2h; default and most 24h); then the "
                     "verdict's exit code.")
    cmd.add_argument("--tables", nargs="?", const="", default=None, metavar="T1,T2",
                     help="How the tables map to the target: the ones that need a look (T1,T2: these; "
                     "--verbose: every table).")
    cmd.epilog = _paragraph(EXITS["status"])
    cmd.set_defaults(handler=commands.cmd_status)


def _accept_arguments(cmd: argparse.ArgumentParser) -> None:
    """init's accept flags, which check and start take too (S41)."""
    cmd.add_argument("--accept-row-count-mismatch", action="store_true",
                     help="Accept tables whose row counts differ between DSQL and the target; "
                     "they are reported as baseline not verified.")
    cmd.add_argument("--exclude-unsupported-tables", action="store_true",
                     help="Exclude tables that cannot be replicated instead of failing. init records them: "
                     "the replicator leaves them out, and later inits keep them out while they cannot be "
                     "replicated.")
    cmd.add_argument("--accept-inactive-slots", action="store_true",
                     help="PostgreSQL: report inactive replication slots as a warning instead of a failure.")
    cmd.add_argument("--accept-rds-superuser", action="store_true",
                     help="PostgreSQL 14 or earlier: accept the replicator's account with rds_superuser, which those "
                     "versions need to set session_replication_role.")
    cmd.add_argument("--accept-target-rows", action="store_true",
                     help="With target.existing: accept replicated tables that hold rows before the first init "
                     "(snapshot: the first load replaces them with DSQL's rows), and foreign keys into them from "
                     "tables outside the replication (not checked while replicating).")


_CONFIRM_TARGET = ("With target.existing, the database's identifier: without a terminal the first init's changes on "
                   "that database are confirmed only with it and --confirm-migration-complete.")


def _again(cmd: argparse.ArgumentParser) -> None:
    # start's children: their remedies name dfr start (S41). Works, listed nowhere.
    cmd.add_argument("--again", choices=["init", "start"], default="init", help=argparse.SUPPRESS)


_CONFIRM_MIGRATION = ("Confirm that the migration from Aurora to DSQL has finished: the application no longer writes "
                      "to Aurora and the migration's replication into DSQL applied its last change and is stopped. "
                      "The first init needs it; in a terminal it is asked instead. With target.existing it also "
                      "needs --confirm-target (in a terminal it asks for the database's name).")
_STRICT = "Treat warnings about the baseline and the Kinesis stream as failures."


def _check_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    _accept_arguments(cmd)
    cmd.add_argument("--strict", action="store_true", help=_STRICT)
    _verbose(cmd)
    _json(cmd)
    cmd.add_argument("--for-start", action="store_true", help=argparse.SUPPRESS)     # start's child (§5.6)
    _again(cmd)
    cmd.epilog = _paragraph(EXITS["check"])
    cmd.set_defaults(handler=commands.cmd_check)


def _logs_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    """S20: the journal's options, which the wrapper passes to journalctl (and only these), and
    --activity's. The program itself reads only the activity log."""
    cmd.add_argument("--activity", action="store_true",
                     help="The commands run on this host: when, who, the command and how it ended; --since, "
                          "--until and --grep filter them, before -n.")
    cmd.add_argument("-n", "--lines", type=_positive_int, default=None, metavar="N",
                     help=f"How many of the latest lines (--activity: commands, default {commands.ACTIVITY_LAST} "
                          "of this fallback).")
    cmd.add_argument("--last", dest="lines", type=_positive_int, help=argparse.SUPPRESS)    # dfr activity's
    cmd.add_argument("-o", "--output", nargs="?", const="", default=None, metavar="FMT",
                     help="journalctl's own lines, in its format FMT (journalctl -o); without it, a line per "
                     "record. --activity --output: the last command in full (what its screen and --verbose "
                     "showed; observability.activity_log_verbose).")
    cmd.add_argument("--errors", action="store_true", help="Errors only.")
    cmd.add_argument("-f", "--follow", action="store_true", help="Follow it.")
    # In UTC: the wrapper runs journalctl with TZ=UTC, as every time dfr prints is UTC.
    # journalctl reads all three (other12): a read filter may take a relative time (STYLE rule 38).
    cmd.add_argument("-S", "--since", metavar="TIME",
                     help=f"From TIME in UTC: '{timeinput.EXAMPLE}', -1h, '30m ago', today or yesterday.")
    cmd.add_argument("-U", "--until", metavar="TIME", help="Up to TIME, in the forms --since takes.")
    cmd.add_argument("-e", "--pager-end", action="store_true", help="Open at the end.")
    cmd.add_argument("--no-pager", action="store_true", help="Print it without a pager.")
    cmd.add_argument("-g", "--grep", metavar="RE",
                     help="Only the lines that match RE (--activity: who, the command or how it ended).")
    cmd.add_argument("-r", "--reverse", action="store_true", help="The newest first.")
    cmd.add_argument("-x", "--catalog", action="store_true", help="journalctl's own lines, with its explanations.")
    cmd.add_argument("-p", "--priority", metavar="PRIO", help="Only this priority or a more urgent one.")
    # The wrapper's: which unit's lines it reads (other31; both by default, a resync's marked resync ·).
    units = cmd.add_mutually_exclusive_group()
    units.add_argument("--resync", action="store_true", help="Only a background resync's lines.")
    units.add_argument("--service", action="store_true", help="Only the service's lines.")
    # The wrapper's view of the journal (S15): journalctl -o json on standard input, a line each out.
    cmd.add_argument("--render", action="store_true", help=argparse.SUPPRESS)
    cmd.set_defaults(handler=commands.cmd_logs)


def _config_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    """dfr config shows and checks (its hidden action view, S18); config set and set-password write."""
    actions = cmd.add_subparsers(dest="config_action", metavar="ACTION", required=True, title="actions", prog=name)
    view = actions.add_parser("view", description=surface.find(("config",)).help)      # dfr config alone (no help)
    _add_common_options(view, top_level=False, sets=surface.find(("config",)).takes_set)
    view.add_argument("keys", nargs="*", metavar="KEY", help="Only these keys (a section shows its keys).")
    view.add_argument("--changed", action="store_true", help="Only the values that differ from the defaults.")
    view.add_argument("--file", default=None, metavar="FILE",
                      help="A candidate file, checked with the installed drop-ins over it; - reads it from standard "
                      "input. Default: the installed configuration.")
    view.add_argument("--label", default=None, help=argparse.SUPPRESS)     # the wrapper's: FILE's path
    _verbose(view, "Every value and where it comes from.")
    _json(view)
    view.set_defaults(handler=commands.cmd_config)
    cmd.bare, cmd.bare_says = view, "shows and checks the configuration"  # type: ignore[attr-defined]
    text = surface.find(("config", "set")).help
    act = actions.add_parser("set", help=text, description=text)
    _add_common_options(act, top_level=False, sets=surface.find(("config", "set")).takes_set)
    act.add_argument("assignments", nargs="+", metavar="KEY=VALUE",
                     help="KEY=VALUE (KEY=null: no value), KEY+=ITEM and KEY-=ITEM (a list), KEY= (take it out of "
                     "config.d/90-local.yaml).")
    _yes(act)
    act.add_argument("--by", choices=["setup-clone", "setup-access"], default=None,
                     help="setup-clone: the values dfr setup clone's script writes, into config.d/50-clone.yaml. "
                     "setup-access: the record dfr setup access's script writes, into config.d/50-access.yaml.")
    act.add_argument(surface.IF_SET, dest="if_set", action="store_true", help=argparse.SUPPRESS)    # unset's alias
    act.set_defaults(handler=commands.cmd_config)
    text = surface.find(("config", "set-password")).help
    act = actions.add_parser("set-password", help=text, description=text)
    _add_common_options(act, top_level=False, sets=surface.find(("config", "set-password")).takes_set)
    act.add_argument("name", metavar="NAME", help="The variable the configuration's password_env names.")
    act.set_defaults(handler=commands.cmd_config)


def _shell_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    cmd.add_argument("--write", action="store_true",
                     help="Open it read-write. Give it right after target or dsql: dfr shell target --write.")
    _yes(cmd, "Kept for scripts: --write asks nothing and runs with or without it.")
    cmd.add_argument("which", choices=["target", "dsql"],
                     help="target (the fallback target, with its account and TLS) or dsql (as "
                     "source.database_role, with an IAM token).")
    cmd.add_argument("rest", nargs=argparse.REMAINDER, metavar="...",
                     help="Passed to psql or mysql, such as -c 'SELECT 1' (-c becomes -e for mysql). "
                     "Input can come from a file: dfr shell target < file.sql. No history is kept. -c, -f and "
                     "standard input run inside BEGIN READ ONLY on DSQL (a guard against mistakes, not a "
                     "security boundary).")
    cmd.set_defaults(handler=commands.cmd_shell)


def _configure_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    what = cmd.add_mutually_exclusive_group()
    what.add_argument("--example", action="store_true",
                      help="Print every setting, commented, instead of asking. Needs no configuration file.")
    # A rehearsal's file from the service's (batch D, other3): dfr --config NAME runs with it.
    what.add_argument("--rehearsal", metavar="NAME", default=None,
                      help="Write NAME.yaml for a rehearsal from config.yaml: another clone, no SNS topic, "
                      "its own namespace. It shows them, then asks; dfr --config NAME runs with it.")
    # A database that exists now (batch F, target.existing): no clone.
    what.add_argument("--target-host", metavar="HOST", default=None,
                      help="A database that exists now (its writer endpoint): the replicator writes into it as it "
                      "is, with no clone (target.existing).")
    cmd.set_defaults(handler=commands.cmd_configure)


def _init_arguments(cmd: argparse.ArgumentParser, name: str = "init") -> None:
    cmd.add_argument("--confirm-migration-complete", action="store_true", help=_CONFIRM_MIGRATION)
    cmd.add_argument("--confirm-target", metavar="ID", default=None, help=_CONFIRM_TARGET)
    _accept_arguments(cmd)
    cmd.add_argument("--strict", action="store_true", help=_STRICT)
    _yes(cmd)
    _verbose(cmd)
    _json(cmd)
    # start's child (S33): the would-change digest it showed. Works, listed nowhere.
    cmd.add_argument("--expect", metavar="DIGEST", default=None, help=argparse.SUPPRESS)
    _again(cmd)
    cmd.set_defaults(handler=commands.cmd_init)


def _start_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    cmd.add_argument("--force", action="store_true",
                     help="Start although the conversion sample before the first start failed.")
    _yes(cmd)
    _verbose(cmd)
    cmd.add_argument("--confirm-migration-complete", action="store_true", help=_CONFIRM_MIGRATION)
    cmd.add_argument("--confirm-target", metavar="ID", default=None, help=_CONFIRM_TARGET)
    _accept_arguments(cmd)
    cmd.epilog = _paragraph(EXITS["start"])
    cmd.set_defaults(handler=commands.cmd_start)


def _stop_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    cmd.add_argument("--disable", action="store_true", help="Also at boot: it stays off until dfr start.")
    _yes(cmd)
    cmd.set_defaults(handler=commands.cmd_stop)


# admin_policy.STEPS' names (a test keeps them equal): the parser does not load the policy's module.
ADMIN_POLICY_STEPS = ("prepare", "cut-over-day", "access", "teardown")


def _setup_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    # prepare was aws before the 2026-12-07 hands-on test: dfr setup aws is an old name (surface.ALIASES).
    # tools, the tools-only block's words (runnable.TOOLS_WORDS), was a machine's alias of
    # --tools-only before batch C; a form of its own since (benchmark rank 7 (a)), for a person who
    # needs the tools in a new admin shell (commands._tools_screen).
    cmd.add_argument("form", nargs="?", default="prepare",
                     choices=["prepare", "clone", "access", "stream", "teardown", "tools", "cloudformation", "sql",
                              "ddl", "admin-policy"],
                     metavar="FORM",
                     help="prepare (the AWS preparation as an AWS CLI script, default: the Kinesis and CDC "
                     "streams, the CDC role, the host's base policy, MySQL's parameter group), clone (the cut over "
                     "day's script: the fallback target and the host's configuration), access (the access script "
                     "of a database that exists now, target.existing: the host's target policy, an ingress rule "
                     "if you name a group, the host's record), stream (the CDC and Kinesis streams), teardown (the AWS part of a teardown, after the host part), tools (the block that "
                     "writes the admin shell's tools, dfr-fetch and dfr-run, into ~/dfr-setup: for a new admin "
                     "shell), cloudformation (the preparation as a template), sql (database roles and grants) or "
                     "ddl (the _dfr_meta DDL, for a DBA to apply), admin-policy (the IAM policy the admin shell's "
                     "credentials need for this deployment, for your IAM team). Printed, never run.")
    # The tools-only block's before tools 5 (runnable.admin_shell_tools, runnable.TOOLS_ONLY): the
    # preparation printed again only for the admin shell's tools, as setup tools is. Hidden, kept for
    # the blocks already pasted. Its activity line is not a preparation's (activity.TOOLS_FORM): a
    # tools refresh between a teardown's two parts no longer ends the record (the review of V1-V7, F1).
    cmd.add_argument(TOOLS_ONLY, dest="tools_only", action="store_true", help=argparse.SUPPRESS)
    # The admin shell's (runnable.PACKED: the blocks and dfr-fetch since tools 5): the script gzip
    # -9 then base64, which Session Manager's 24,000-character cut no longer binds. A machine's
    # option, as --tools-only: hidden (S26), since base64 on a terminal is unreadable; the saved
    # file is what a person reads (F6).
    cmd.add_argument(PACKED, dest="packed", action="store_true", help=argparse.SUPPRESS)
    # One step's admin policy, whole (the review of batch D, D-UX-12): admin_policy.STEPS.
    cmd.add_argument("--step", choices=ADMIN_POLICY_STEPS, metavar="STEP",
                     help="With admin-policy: one step's policy, whole (prepare, cut-over-day, or access for "
                     "target.existing, or teardown), for a managed policy a step.")
    cmd.set_defaults(handler=commands.cmd_setup)


def _teardown_arguments(cmd: argparse.ArgumentParser, name: str) -> None:
    cmd.add_argument("--yes", action="store_true", help="Take the host part down without asking (for scripts).")
    cmd.add_argument("--delete-clone", action="store_true",
                     help="Without a rollback: delete the clone too, with a final snapshot.")
    cmd.set_defaults(handler=commands.cmd_teardown)


def _run_arguments(cmd: argparse.ArgumentParser, name: str = "run") -> None:
    # Each does something else entirely; together one would be skipped without a word.
    what = cmd.add_mutually_exclusive_group()
    what.add_argument("--check", action="store_true",
                      help="Say whether replication would start now, as dfr start checks it, and change nothing: "
                      "exit 0 "
                      "it would, 1 it would not, 2 invalid configuration, 3 cannot tell, 4 frozen.")
    what.add_argument(
        "--reset-crash-limit", action="store_true",
        help="After repeated fatal errors stopped the restarts (policy.crash_loop_limit), let the service "
        "start again, then exit. Start it afterwards.",
    )
    what.add_argument("--dry-run", action="store_true",
                      help="Read and convert real CDC records without writing anything (no target rows, "
                      "checkpoints or lease); print per-table results. Safe while replication is on.")
    # Default None: cmd_run refuses them without --dry-run and fills in the defaults.
    cmd.add_argument("--duration", type=_duration, default=None, metavar="TIME",
                     help=f"--dry-run: stop after this long, e.g. 30s, 2m, 1h "
                     f"(default {commands.DRY_RUN_SECONDS / 60:g}m).")
    cmd.add_argument("--max-records", type=_positive_int, default=None, metavar="N",
                     help=f"--dry-run: stop after this many records (default {commands.DRY_RUN_RECORDS:,}).")
    _yes(cmd, "In a terminal: start without asking.")
    _verbose(cmd, "--check or --dry-run: also the passed checks, the facts and every detail.")
    _json(cmd)
    cmd.set_defaults(handler=commands.cmd_run)


_COMMAND_ARGUMENTS = {
    "status": _status_arguments, "check": _check_arguments, "logs": _logs_arguments, "config": _config_arguments,
    "shell": _shell_arguments, "configure": _configure_arguments, "init": _init_arguments,
    "start": _start_arguments, "stop": _stop_arguments,
    "verify": lambda cmd, name: _verify_arguments(cmd), "rollback": lambda cmd, name: _rollback_arguments(cmd),
    "teardown": _teardown_arguments, "setup": _setup_arguments, "run": _run_arguments,
}


def _positive_seconds(value: str) -> float:
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{value!r} is not a number of seconds") from None
    if seconds < 1:
        raise argparse.ArgumentTypeError("must be at least 1 second")
    return seconds


def _duration(value: str) -> float:
    """``30s``, ``2m``, ``1h`` or a number of seconds: the unit goes with the value."""
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([smh]?)\s*", value.lower())
    if not match:
        raise argparse.ArgumentTypeError(f"{value!r} is not a duration such as 30s, 2m or 1h")
    seconds = float(match.group(1)) * {"": 1, "s": 1, "m": 60, "h": 3600}[match.group(2)]
    if seconds < 1:
        raise argparse.ArgumentTypeError("must be at least 1 second")
    return seconds


def _between(low: float, high: float, bounds: str) -> Callable[[str], float]:
    """A ``_duration`` from ``low`` to ``high`` seconds (``rollback --wait``, ``status --timeout``);
    ``bounds``: them as the help says them (``10s to 24h``)."""
    def parse(value: str) -> float:
        seconds = _duration(value)
        if not low <= seconds <= high:
            raise argparse.ArgumentTypeError(f"must be from {bounds}")
        return seconds

    return parse


def _time_option(parser: argparse.ArgumentParser, option: str, *, oldest: bool = False) -> Callable[[str], str]:
    """The type of a time a write takes (``reset --to``, with ``oldest`` too; ``replay --since``):
    ``timeinput.moment``'s grammar (STYLE rule 38), checked before Kinesis is asked. It gives the
    text as typed, so that the preview's ``--yes`` line hands back what was typed. A refusal is
    ``parser``'s (``_Parser.time_refused``): the error without a usage line, exit 2."""
    def parse(value: str) -> str:
        if oldest and value == "oldest":
            return value
        try:
            timeinput.moment(value, option)
        except timeinput.TimeRefused as refused:
            if oldest and refused.suggestion is None:
                refused.action = f"give oldest, or a date and a time, e.g. {timeinput.EXAMPLE}"
            parser.time_refused(refused, value)  # type: ignore[attr-defined]
        return value

    return parse


def _in_utc_words(words: Sequence[str], option: str, value: str, suggestion: str) -> Optional[list[str]]:
    """``words`` with ``option``'s ``value`` (``--to VALUE`` or ``--to=VALUE``, the first) given as
    ``suggestion`` (``--to SUGGESTION``), and without ``--yes`` (D2: the same command, previewed
    again before it asks); None when the value is not found as typed."""
    out = list(words)
    for i, word in enumerate(out):
        if word == option and out[i + 1:i + 2] == [value]:
            out[i:i + 2] = [option, suggestion]
            break
        if word == f"{option}={value}":
            out[i:i + 1] = [option, suggestion]
            break
    else:
        return None
    return [word for word in out if word != "--yes"]


def _positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{value!r} is not a whole number") from None
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


class _JoinTables(argparse.Action):
    """``--tables a,b --tables c`` means ``a,b,c``.

    --pk, --id, --shard and --tx are repeatable, so an operator repeats --tables too. A plain
    store keeps only the last, and verify would report "all tables match" for a narrower scan
    than the one typed. The value stays one comma-separated string, as the handlers read it."""

    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace,
                 values: object, option_string: Optional[str] = None) -> None:
        earlier = getattr(namespace, self.dest, None)
        setattr(namespace, self.dest, f"{earlier},{values}" if earlier else values)


def _verify_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--tables", action=_JoinTables, metavar="T1,T2",
                        help="DSQL tables (schema.table), comma-separated or repeated. "
                        "Default: every replicated table.")
    parser.add_argument("--pk", action="append", default=[], metavar="VALUE",
                        help="Compare one row of the one table --tables names: its primary key value, one per key "
                        "column in key order (repeatable).")
    parser.add_argument("--show-values", action="store_true", help="Print the row's values (with --pk).")
    # Rows per comparison (default verify.chunk_rows): works, listed nowhere (S26).
    parser.add_argument("--chunk-rows", type=_positive_int, help=argparse.SUPPRESS)
    parser.add_argument("--max-dsql-qps", type=float, metavar="QPS",
                        help="Most DSQL queries per second (default verify.source_rps).")
    parser.add_argument("--wait-for-replication", action="store_true",
                        help="Before comparing each chunk, wait until the replicator has passed the DSQL read time "
                        "(needs the canary).")
    parser.add_argument("--skip-extra-rows", action="store_true",
                        help="Skip the search for target rows that DSQL does not have. Missing or different rows "
                        "are still recorded as a mismatch, but the pass is never recorded as a match "
                        "(no last-known-good).")
    _yes(parser, "Kept for scripts: verify asks nothing and compares with or without it.")
    _verbose(parser)
    _json(parser)
    parser.epilog = _epilog(_example_of(("verify",)), _paragraph(EXITS["verify"]))
    parser.set_defaults(handler=commands.cmd_verify)


def _resync_arguments(parser: argparse.ArgumentParser) -> None:
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--tables", action=_JoinTables, metavar="T1,T2",
                       help="DSQL tables to reload (schema.table), comma-separated or repeated.")
    which.add_argument("--all", dest="every", action="store_true", help="Every replicated table.")
    # Rows per chunk and target transaction (default 5000); lower it if DSQL reports a limit.
    parser.add_argument("--chunk-rows", type=_positive_int, default=5000, help=argparse.SUPPRESS)
    parser.add_argument("--restart", action="store_true", help="Start over instead of resuming an interrupted run.")
    parser.add_argument("--yes", action="store_true",
                        help="Confirm: target rows are replaced with DSQL's and rows DSQL lacks are deleted. "
                        "Without it, the command shows what it would change and changes nothing.")
    # The transient unit's (D46): run here, in this process, whatever the terminal.
    parser.add_argument("--foreground", action="store_true", help=argparse.SUPPRESS)
    _verbose(parser)
    _json(parser)
    parser.set_defaults(handler=commands.cmd_resync)


def _glued(text: str) -> str:
    """``text`` with an exit code glued to the word after it (``4 FROZEN``) and to ``exit`` before
    it (``exit 0``: the review of batch D, D-UX-10), by no-break spaces that the wrap keeps
    together; the caller puts the spaces back."""
    glued = re.sub(r"(?<![\w.-])(\d) ", "\\1\u00a0", text)
    return re.sub(r"\b([Ee]xit:?) (\d)", "\\1\u00a0\\2", glued)


def _paragraph(text: str) -> str:
    """An epilog's paragraph, wrapped at the help's width (the formatter keeps an epilog as it is
    given); an exit code stays on the line of the word after it (``4 FROZEN``), and of ``exit``."""
    filled = textwrap.fill(_glued(text), width=_HELP_WIDTH, break_long_words=False, break_on_hyphens=False)
    return filled.replace("\u00a0", " ")


def _example(lead: str, *words: str) -> str:
    """``lead``, then the command at indent 2, wrapped as a pasted command is (``wrap_command``)."""
    from ..runnable import wrap_command

    return "\n".join([lead, *wrap_command(dfr(*words).text, indent=2)])


def _epilog(*paragraphs: str) -> str:
    return "\n\n".join(paragraphs)


# Each command's exit codes, at the end of its help (other9 of the 2026-12-09 CLI benchmark): the
# runbook's Exit codes, in its words (test_help checks them against it). 130 is every command's.
EXITS = {
    "status": "Exit: 0 READY, 1 DEGRADED, 2 BROKEN, 3 unavailable (or a usage error, or a bug in dfr), 4 FROZEN; "
              "with --tables, 0, or 3.",
    "check": "Exit: 0 replication would start, 1 a check says no, 2 the configuration is invalid, 3 it cannot "
             "tell, 4 frozen.",
    "verify": "Exit: 0 every table matches, 1 a difference was found, 3 a table could not be compared and none "
              "differed, or a bug in dfr.",
    # No 4: a rollback on a frozen target says so with 0 or 1; 4 is run's. 3 is a bug in its dry
    # run only (bug_exit): a bug after the questions may have frozen, and keeps 1.
    "rollback": "Exit: 0 rolled back (the dry run: it would), 1 a check fails or a step failed, 2 another target "
                "than init recorded, --wait not alone in a terminal, or only previewed, 3 a bug in dfr during the "
                "dry run.",
    "start": "Exit: 0 started, restarted or nothing to do, 1 not started, 2 another configuration, a preview, after "
             "a state drop or a teardown, or a change since it was shown, 3 it cannot tell before the first start, "
             "4 frozen.",
}
# The values whose form is not plain, each with an example a test parses (other9).
RESET_EXAMPLE = ("admin", "checkpoint", "reset", "--all", "--to", timeinput.EXAMPLE)
REPLAY_EXAMPLE = ("admin", "checkpoint", "replay", "--table", "app.orders", "--since", timeinput.EXAMPLE)
VERIFY_EXAMPLE = ("verify", "--tables", "app.order_items", "--pk", "42", "--pk", "7")
EXAMPLES = {
    ("admin", "checkpoint", "reset"): ("Example, every shard from a time:", RESET_EXAMPLE),
    ("admin", "checkpoint", "replay"): ("Example, one table's records from a time:", REPLAY_EXAMPLE),
    ("verify",): ("Example, one row of a two-column primary key, its values in key order:", VERIFY_EXAMPLE),
}


def _example_of(path: tuple[str, ...]) -> str:
    lead, words = EXAMPLES[path]
    return _example(lead, *words)


# What each form of rollback does, in a terminal and without one (qw16 of the 2026-12-09 CLI
# benchmark; decision 3 of 2026-12-18, G10-05 and G10-06: the reason, then one confirm word): the
# help's last lines, wrapped at the help's width (the formatter keeps an epilog as it is given);
# its exit codes after them (other9).
ROLLBACK_EPILOG = _paragraph(
    "Alone, in a terminal: the checks and what would change, then the reason and one word: rollback when "
    "the checks are clean, force when a check fails (the preview lists what force accepts). Without a "
    "terminal: the dry run (exit 0 when it would roll back, 1 when a check fails). --apply in a terminal: "
    "the same screen, then only the word (--reason gives the reason, --force lets the word be force, --yes "
    "asks nothing). --apply without a terminal rolls back at once: for scripts. --verify compares every "
    "table with the checks, without asking. --wait, alone in a terminal: "
    "when every check that fails passes by waiting (the writes, the lag), check again until they pass, "
    "then the reason and the word.")


def _rollback_arguments(parser: argparse.ArgumentParser) -> None:
    # No flag: in a terminal the rollback's own flow, which asks (D36); otherwise the dry run.
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", dest="mode", action="store_const", const="apply", default="rollback",
                      help="Roll back: freeze replication, advance sequences and AUTO_INCREMENT, restore dropped "
                      "triggers. Needs --reason. In a terminal it shows the checks and asks one word: rollback, or "
                      "force when a check fails and --force is given; --yes asks nothing. Refuses while a check "
                      "fails, unless --force.")
    mode.add_argument("--dry-run", dest="mode", action="store_const", const="dry-run",
                      help="Rehearse it: every check, the trust report and the plan, timed and recorded as a dry "
                      "run. Asks nothing; changes neither data nor replication state.")
    # Taken out with no alias (S44): typed, a usage error naming the dry run; nothing runs.
    parser.add_argument("--drill", action=_Gone, what="rollback --drill", note="the rehearsal",
                        replaced_by=("rollback", "--dry-run"))
    parser.add_argument("--force", action="store_true",
                        help="With --apply: proceed although checks failed (they are recorded with the rollback).")
    parser.add_argument("--verify", action="store_true",
                        help="Also compare every table with DSQL as of the replicated time (needs DSQL). It asks "
                        "nothing, with or without a terminal.")
    parser.add_argument("--wait", type=_between(30, 30 * 60, "30s to 30m"), default=None, metavar="TIME",
                        help="Alone in a terminal: wait up to TIME (30s to 30m) for checks that pass by waiting "
                        "(the writes, the lag), then the reason and the word; it accepts nothing for you.")
    _yes(parser, "With --apply: ask nothing (for scripts).")
    parser.add_argument("--reason", metavar="TEXT", help="With --apply (required): why, recorded with the freeze.")
    # Rows per orphan-scan query (default 10000).
    parser.add_argument("--chunk-rows", type=_positive_int, default=10_000, help=argparse.SUPPRESS)
    _verbose(parser)
    _json(parser)
    parser.epilog = _epilog(ROLLBACK_EPILOG, _paragraph(EXITS["rollback"]))
    parser.set_defaults(handler=commands.cmd_rollback)


def _checkpoint_arguments(parser: argparse.ArgumentParser, action: str) -> None:
    if action == "show":            # dfr admin checkpoint alone
        # Listed in the help's "alone, or with these" section, as admin dlq's options (CRIT-08).
        _verbose(parser, "Also each shard's sequence number, parents and lease owner.")
        _json(parser)
        parser.set_defaults(handler=commands.cmd_checkpoint_show)
    elif action == "reset":
        which = parser.add_mutually_exclusive_group()
        which.add_argument("--shard", dest="shards", action="append", default=[], metavar="ID",
                           help="Shard to reset (repeatable).")
        which.add_argument("--all", dest="all_shards", action="store_true", help="Every shard in the stream.")
        # One time grammar (STYLE rule 38): dfr's own form or ISO with a zone; none is never UTC.
        parser.add_argument("--to", type=_time_option(parser, "--to", oldest=True), metavar="oldest|TIME",
                            help="oldest: the oldest record Kinesis still holds; or TIME, when records arrived, "
                            f"within the retention: '{timeinput.EXAMPLE}', or ISO 8601 with Z or an offset.")
        parser.add_argument("--yes", action="store_true", help="Confirm the change.")
        parser.add_argument("--accept-stream-replaced", action="store_true",
                            help="With --all: the CDC or Kinesis stream was replaced on purpose; record the "
                            "current one. Rebuild the baseline with admin resync afterwards.")
        _verbose(parser)
        _json(parser)
        parser.epilog = _example_of(("admin", "checkpoint", "reset"))
        parser.set_defaults(handler=commands.cmd_checkpoint_reset)
    else:
        parser.add_argument("--shard", metavar="ID", help="Range replay: the shard.")
        parser.add_argument("--from", dest="from_seq", metavar="SEQ", help="Range replay: first sequence number.")
        parser.add_argument("--to", dest="to_seq", metavar="SEQ", help="Range replay: last sequence number.")
        parser.add_argument("--table", metavar="SCHEMA.TABLE",
                            help="Table replay: the DSQL table; every record of it since --since, or of one key with --pk.")
        parser.add_argument("--pk", action="append", default=[], metavar="VALUE",
                            help="Table replay of one key: key value, one per key column (repeatable); "
                            "dfr admin dlq shows id=5 for --pk 5.")
        parser.add_argument("--since", type=_time_option(parser, "--since"), metavar="TIME",
                            help=f"Table replay: read every shard from TIME: '{timeinput.EXAMPLE}', or ISO 8601 "
                            "with Z or an offset.")
        _yes(parser, "Apply them again without asking (for scripts).")
        _json(parser)
        parser.epilog = _example_of(("admin", "checkpoint", "replay"))
        parser.set_defaults(handler=commands.cmd_checkpoint_replay)


def _dlq_arguments(parser: argparse.ArgumentParser, action: str) -> None:
    if action == "list":            # dfr admin dlq alone
        parser.add_argument("--status", choices=["pending", "replayed", "all"], default="pending",
                            help="Which dead letters (default pending).")
        parser.add_argument("--table", metavar="SCHEMA.TABLE", help="Only this DSQL table (as status names it).")
        parser.add_argument("--limit", type=_positive_int, default=50, metavar="N",
                            help="Most rows to list (default 50).")
        parser.add_argument("--verbose", "-v", action="store_true",
                            help="Also the error class, the shard and the sequence number of each.")
        parser.add_argument("--raw", action="store_true", help="With --json: each record's raw JSON too.")
        _json(parser)
        parser.set_defaults(handler=commands.cmd_dlq_list)
        return
    parser.add_argument("--id", dest="ids", type=_positive_int, action="append", default=[], metavar="N",
                        help="Dead letter id (repeatable).")
    if action == "replay":
        parser.add_argument("--all", dest="every", action="store_true", help="Every pending dead letter.")
        parser.add_argument("--table", metavar="SCHEMA.TABLE", help="Every pending dead letter of this DSQL table.")
        parser.add_argument("--yes", action="store_true", help="Confirm the replay.")
        _json(parser)
        parser.set_defaults(handler=commands.cmd_dlq_replay)
    else:
        parser.add_argument("--replayed", action="store_true", help="Every replayed dead letter.")
        parser.add_argument("--all", dest="every", action="store_true", help="Every dead letter, pending included.")
        parser.add_argument("--yes", action="store_true", help="Confirm the deletion.")
        parser.set_defaults(handler=commands.cmd_dlq_purge)


def _mapping_arguments(parser: argparse.ArgumentParser, action: str) -> None:
    if action == "refresh":
        _yes(parser, "Cache them without asking (for scripts).")
        _verbose(parser)
        _json(parser)
    parser.set_defaults(handler={"refresh": commands.cmd_mapping_refresh,
                                 "export": commands.cmd_mapping_export}[action])


def _state_arguments(parser: argparse.ArgumentParser, action: str) -> None:
    parser.add_argument("--yes", action="store_true", help="Confirm the change.")
    if action == "unfreeze":
        parser.add_argument("--reason", metavar="TEXT",
                            help="With --yes (required): why, recorded with the unfreeze.")
    if action == "drop":
        parser.add_argument("--force", action="store_true",
                            help="Drop even though saved trigger definitions have not been restored.")
        parser.add_argument("--drop-freeze", action="store_true",
                            help="On a frozen target (after a rollback): drop the freeze record with _dfr_meta.")
        parser.add_argument("--drop-shared-canary", action="store_true",
                            help="Drop the DSQL canary even though another replicator on the cluster writes it.")
    parser.set_defaults(handler={"unfreeze": commands.cmd_state_unfreeze, "reset": commands.cmd_state_reset,
                                 "drop": commands.cmd_state_drop}[action])


def _transactions_arguments(parser: argparse.ArgumentParser, action: str) -> None:
    if action == "show":            # dfr admin transactions alone
        parser.add_argument("--status", dest="statuses", action="append", choices=["open", "incomplete", "acked",
                                                                                  "complete"],
                            help="Status to list (repeatable). Default: incomplete.")
        parser.add_argument("--limit", type=int, default=50, metavar="N", help="Most transactions to list (default 50).")
        _json(parser)
        parser.set_defaults(handler=commands.cmd_transactions_show)
    else:
        parser.add_argument("--tx", dest="tx_ids", action="append", default=[], metavar="TX_ID",
                            help="Transaction to acknowledge (repeatable).")
        parser.add_argument("--all", dest="ack_all", action="store_true",
                            help="Acknowledge every incomplete transaction.")
        parser.add_argument("--yes", action="store_true", help="Confirm the acknowledgement.")
        parser.set_defaults(handler=commands.cmd_transactions_ack)


_ADMIN_ARGUMENTS = {"checkpoint": _checkpoint_arguments, "mapping": _mapping_arguments, "dlq": _dlq_arguments,
                    "state": _state_arguments, "transactions": _transactions_arguments}


def split_config(argv: Sequence[str]) -> tuple[Optional[str], list[str]]:
    """The configuration file, and the arguments without it.

    The candidate is the first word that is neither an option (nor the value after a bare --set,
    the one option before the command that takes a value) nor a command name. It is the file when
    the command comes next (only root options between), when it looks like a file (``.yaml``,
    ``.yml``, a ``/``) or names one, or when the rest asks only for help or the version.

    Otherwise it is left in place, so argparse reports it as an unknown command and lists the
    commands: ``stauts`` with DFR_CONFIG set, or ``cutbak --apply --reason run``, where ``run``
    is the value of --reason, not the command."""
    words = list(argv)
    positions: list[int] = []
    i = 0
    while i < len(words):
        if words[i].startswith("-"):
            i += 2 if words[i] in _VALUED else 1
            continue
        positions.append(i)
        i += 1
    if not positions or words[positions[0]] in _COMMANDS:
        return None, words
    first = positions[0]
    word = words[first]
    after = _next_word(words, first + 1)
    if not (after in _COMMANDS
            or (after is None and any(w in _HELP_OPTIONS for w in words))
            or _YAML_WORD.search(word) or "/" in word or os.path.isfile(word)):
        return None, words
    return word, words[:first] + words[first + 1:]


def _next_word(words: Sequence[str], start: int) -> Optional[str]:
    """The first word from ``start`` that is not a root option (or a bare --set's value); None at the end.

    Any other option there (``cutbak --apply``) means the word before it was the command."""
    i = start
    while i < len(words):
        name = words[i].partition("=")[0]
        if name not in _ROOT_OPTIONS:
            return words[i]
        i += 2 if words[i] in _VALUED else 1
    return None


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """The words as parsed: the configuration file taken out (``split_config``), an old name
    turned into its new words (``surface.rewrite``; its notice in ``args.notice``, None
    otherwise), no command at all being dfr alone (``cmd_next``)."""
    config, rest = split_config(sys.argv[1:] if argv is None else argv)
    words, notice = surface.rewrite(rest)
    words = _relative_times(words)
    parser = build_parser(config, status=_next_word(words, 0) == "status", words=words)
    args = parser.parse_args(words)
    args.config = config
    args.overrides = [value for dest in _SET_DESTS for value in getattr(args, dest, [])]
    args.notice = notice
    if args.command is None:
        args.verbose, args.as_json = args.root_verbose, args.root_json
    else:
        for flag, given in (("--verbose", args.root_verbose), ("--json", args.root_json)):
            if given:
                parser.error(f"{flag} goes after the command: {prog()} {args.command} {flag}")
    if args.command == "shell":
        _lift_shell_options(args)
    return args


# A relative time after dfr logs' --since or --until (``-1h``): argparse reads a word that starts
# with a dash as an option, so it is joined to its option first (``--since=-1h``; other30).
_TIME_OPTIONS = {"-S": "--since", "--since": "--since", "-U": "--until", "--until": "--until"}
_RELATIVE_WORD = re.compile(r"-\d+[smhdw]", re.IGNORECASE)


def _relative_times(words: Sequence[str]) -> list[str]:
    """``logs --since -1h`` as ``logs --since=-1h``, only after the word logs."""
    words = list(words)
    if "logs" not in words:
        return words
    at = words.index("logs") + 1
    joined, rest = words[:at], words[at:]
    skip = False
    for i, word in enumerate(rest):
        if skip:
            skip = False
            continue
        following = rest[i + 1] if i + 1 < len(rest) else None
        if word in _TIME_OPTIONS and following is not None and _RELATIVE_WORD.fullmatch(following):
            joined.append(f"{_TIME_OPTIONS[word]}={following}")
            skip = True
        else:
            joined.append(word)
    return joined


def _lift_shell_options(args: argparse.Namespace) -> None:
    """The shell's own options right after target or dsql (``dfr shell target --write -c …``):
    argparse leaves them in the client's words; they are the tool's (S22, S23)."""
    rest = list(args.rest)
    while rest[:1] in (["--write"], ["--yes"]):
        setattr(args, rest.pop(0)[2:], True)
    args.rest = rest


def _taken_down(err: ReplicatorError, args: argparse.Namespace) -> Optional[ReplicatorError]:
    """``host_state.taken_down`` for a command that raised a failed open (verify, the shells, the admin
    verbs, rollback, resync), with its exit code kept; the AWS client is made only when a teardown is
    recorded. Never for dfr teardown, whose own error is what the person has to clear."""
    from .. import host_state, services
    from ..config.layers import last_loaded

    loaded = last_loaded()
    if loaded is None or args.command in ("teardown", "setup"):
        return None
    cfg = loaded.config
    found = host_state.taken_down(cfg, err, client=lambda: services.default_services(cfg).aws)
    if found is not None:
        found.exit_code = err.exit_code
    return found


def _report(err: ReplicatorError, *, debug: bool, no_color: bool, args: Optional[argparse.Namespace] = None) -> None:
    """The error block on stderr (each line with priority err, ``<3>``, when stderr is the journal:
    ``dfr logs --errors`` finds it); with ``--json``, also the error as a document on stdout. A
    bug whose crash file could not be written has its report after the block (``trace: not
    written (…); it follows below``, STYLE rule 32); ``--debug`` adds the traceback otherwise."""
    from ..logs import to_journal

    if args is not None and getattr(args, "as_json", False):
        from .report import error_json

        document = error_json(err, command=command_words(args), config=commands.config_path(args))
        # status --watch --json writes one document per line: the error is one line too.
        watching = getattr(args, "watch", None) is not None
        sys.stdout.write(json.dumps(document, indent=None if watching else 2, default=str,
                                    separators=(",", ":") if watching else None) + "\n")
    journal = to_journal(sys.stderr)
    color = color_enabled(sys.stderr, no_color=no_color) and not journal
    # AWS's whole answer (err.detail) with --verbose or --debug (STYLE rule 6). Masked before the
    # color goes on (format_error's mask): a mask after it could take a color's end with a secret.
    # The journal gets no copy markers and no blank line: it is no screen (logs.journal_lines).
    verbose = debug or bool(args is not None and getattr(args, "verbose", False))
    # The journal is a log, no screen: it gets the full rendering (the why and AWS's whole answer
    # too; decision 1 of the 2026-12-18 redesign: the log holds what leaves the screen).
    text = format_error(err, color=color, verbose=verbose or journal, mask=redact, screen=not journal)
    if journal:
        text = "\n".join(f"<3>{line}" for line in text.splitlines())
        sys.stderr.write(text + "\n")
    else:
        # The record keeps the full rendering (the why, AWS's answer, the detail: decision 1 of
        # the 2026-12-18 redesign), the screen only what blocks and the one next:.
        full = None if verbose else format_error(err, verbose=True, mask=redact, screen=True)
        activity.show(sys.stderr, text + "\n", full=None if full is None else full.rstrip("\n") + "\n")
    if err.trace_text:
        below = err.trace_text.rstrip("\n")
        if journal:
            below = "\n".join(f"<3>{line}" for line in below.splitlines())
        sys.stderr.write("\n" + below + "\n")
    elif debug:
        sys.stderr.write(redact(traceback.format_exc()))


def command_words(args: argparse.Namespace) -> str:
    """The command as its JSON documents name it: its words as typed in the new names (a bare
    noun without its hidden action: ``admin dlq``, ``config``), the shell's side (``shell
    target``) and run's mode (``run --check``); "" for dfr alone."""
    found = list(surface.path_of(args))
    if len(found) > 1 and surface.BARE_NOUNS.get(tuple(found[:-1])) == found[-1]:
        found.pop()
    if getattr(args, "command", None) == "shell" and getattr(args, "which", None):
        found.append(args.which)
    if getattr(args, "command", None) == "run":
        found += [flag for flag, given in (("--check", getattr(args, "check", False)),
                                           ("--dry-run", getattr(args, "dry_run", False))) if given]
    return " ".join(found)


def _where(exc: BaseException) -> Optional[str]:
    """The line the error was raised at, for the bug report: ``at cli/commands.py:384 in cmd_status``.
    The tool's own line when there is one: the last call it made, not a line deep in a library."""
    frames = traceback.extract_tb(exc.__traceback__)
    if not frames:
        return None
    marker = "/dsql_fallback_replicator/"
    ours = [frame for frame in frames if marker in frame.filename.replace(os.sep, "/")]
    frame = (ours or frames)[-1]
    path = frame.filename.replace(os.sep, "/")
    short = path.split(marker, 1)[1] if marker in path else os.path.basename(path)
    return f"at {short}:{frame.lineno} in {frame.name}"


def internal_error(exc: BaseException, what: str, *, write: bool, stands: Optional[Command] = None,
                   exit_code: Optional[int] = None) -> ReplicatorError:
    """A real bug: the error with its type and the line it was raised at (F96, E15), its crash file
    written (``crash.write``: the redacted traceback, always, without ``--debug``), and the bug
    report's steps (``crash.bug``, D15 of batch B): never "run it again". ``write``: the command
    may have changed something, so ``next:`` says not to run it again to get the trace and gives
    ``stands``, what says where it stands (``dfr``, the default; ``dfr rollback --dry-run``), then
    ``then:`` asks for the file and ``dfr --version`` in a GitHub issue; a read-only command has
    only that last step, as its ``next:``."""
    # A message of a line too long for the screen's masking is cut as the crash file cuts it.
    said = "\n".join(crash.shortened(line) for line in str(exc).strip().splitlines())
    why = "\n".join(part for part in (f"{type(exc).__name__}: {said}" if said else type(exc).__name__, _where(exc))
                    if part)
    err = ReplicatorError(what, why=why, exit_code=exit_code, kind="internal")  # type: ignore[arg-type]
    return crash.bug(err, crash.write(exc), write=write, stands=stands or Command("dfr"))


def where_it_stands(args: argparse.Namespace) -> Command:
    """What says where a command that hit a bug left things, for its configuration: ``dfr``
    alone (``host_state.alone``: the program with a rehearsal's file); a rollback that may have
    frozen the target, its dry run (``dfr rollback --dry-run``)."""
    from ..host_state import alone
    from ..runnable import HOST_CONFIG, program_command

    config = commands.config_path(args)
    if command_words(args) == "rollback" and getattr(args, "mode", None) != "dry-run":
        if os.path.abspath(config) != HOST_CONFIG:
            return program_command(config, "rollback", "--dry-run")
        return dfr("rollback", "--dry-run")
    return alone(config)


# A bug's exit (other18 of the 2026-12-09 CLI benchmark, D41, STYLE rule 41): 3 where a script
# reads 1 as an answer, never as "it broke": verify (1, a difference), the rollback's dry run (1, a
# check fails) and dfr alone; status's (1 DEGRADED) is 3 in cmd_status already, and here too for a
# bug outside it. check, run --check, run --dry-run (start's sample) and init keep 1: dfr start
# reads their 3 as "cannot tell", which after the first start goes on.
BUG_EXIT = int(ExitCode.SENTINEL)


def bug_exit(args: argparse.Namespace) -> Optional[int]:
    """``BUG_EXIT`` for verify (every form), ``rollback --dry-run``, a rollback alone where it runs
    the dry run (no terminal, or ``--json``: ``cutback_cmd``'s rule), status and dfr alone; None
    (the error's own, 1) for every other command."""
    from . import prompt

    words = command_words(args)
    if words in ("", "verify", "status"):
        return BUG_EXIT
    if words == "rollback":
        mode = getattr(args, "mode", None)
        if mode == "dry-run" or mode == "rollback" and (getattr(args, "as_json", False) or not prompt.interactive()):
            return BUG_EXIT
    return None


# Calls about the stream itself: ResourceNotFoundException from them means the stream is gone.
_STREAM_CALLS = frozenset({"ListShards", "DescribeStreamSummary", "ListStreamConsumers"})


def kinesis_failure(exc: "KinesisError", *, run: bool = False) -> ReplicatorError:
    """A Kinesis failure that reached the command line, as an error the operator can act on.

    Kinesis errors are not ``ReplicatorError``s on purpose (the replicator retries them without a
    limit), so without this an outage during an admin command, or at the replicator's start, read
    as an internal bug.
    ``run``: the command was run (not ``--dry-run``), which systemd restarts without counting an
    outage; nothing else is restarted.

    Its ``code`` is the runbook's, which the JSON error document carries as ``error.code`` (other25
    of the 2026-12-09 CLI benchmark, STYLE rule 42): ``kinesis_missing`` for a stream not found,
    ``kinesis_unreachable`` for an outage, throttling or AWS's side; none for a missing shard,
    which the runbook's rows do not mean. A denial is ``aws_error``'s: ``aws_denied``, with the
    runbook's ``kinesis_denied`` as its ``runbook_code`` (the review of batch D, D-C1)."""
    from ..source.aws import SERVER_ACTION, short_name
    from ..source.kinesis import KinesisThrottled, KinesisUnavailable, ShardNotFound

    # The stream by its short name in the verdict, its ARN once in the detail (E20, S27).
    name = short_name(exc.stream_arn) if exc.stream_arn else "(the configured stream)"
    detail = exc.stream_arn or None
    if isinstance(exc, ShardNotFound):
        # A shard-level call on a deleted stream answers "Stream ... not found", not about the shard.
        if exc.call is None or exc.call in _STREAM_CALLS or str(exc).lower().startswith("stream "):
            return ReplicatorError(
                f"Kinesis stream {name} was not found",
                why=f"{exc} ({exc.stream_arn})" if exc.stream_arn and str(exc) else str(exc) or None,
                action="check source.kinesis_stream_arn; if the stream was replaced on purpose, point "
                       "source.kinesis_stream_arn (and source.cdc_stream_id, where the file sets it) at the new "
                       "streams, then read them from the oldest record, start, and load the tables again (runbook, "
                       "CDC stream FAILED)",
                commands=rebuild_after_stream_replaced_commands(), code="kinesis_missing",
            )
        return ReplicatorError(
            f"a shard of Kinesis stream {name} was not found",
            why=str(exc) or None, detail=detail,
            action="check the shard ID: a shard whose records are all past the retention period no longer exists; "
                   "the shards there are",
            commands=(checkpoint_show_command(),),
        )
    outage = run and isinstance(exc, (KinesisThrottled, KinesisUnavailable))
    code = "kinesis_unreachable" if isinstance(exc, (KinesisThrottled, KinesisUnavailable)) else None
    said = str(exc).removeprefix(f"{exc.call}: ") if exc.call else str(exc)
    if isinstance(exc, KinesisThrottled):
        note = ("wait a minute and run it again, and check that no other reader (a rehearsal) uses this stream: "
                "Kinesis limited the calls")
        return ReplicatorError(f"Kinesis stream {name} is limiting the calls ({exc.call or 'Kinesis'})",
                               why=said or type(exc).__name__, detail=detail, code=code,
                               action=with_restarts(note) if outage else note)  # exits the replicator does not count
    if getattr(exc, "server", False):
        # An HTTP 5xx or a server-side code: AWS's side, try again (STYLE rule 6, E8; R3-2), as
        # aws_error says for the same codes; never this host's network path.
        return ReplicatorError(f"Kinesis stream {name} failed on AWS's side ({exc.call or 'Kinesis'})",
                               why=said or type(exc).__name__, detail=detail, code=code,
                               action=with_restarts(SERVER_ACTION) if outage else SERVER_ACTION)
    # An outage or no credentials: AccessDenied never comes this way (aws_error has it), so no
    # policy and no preparation script here (E12).
    note = "check this host's network path to Kinesis (a VPC endpoint or NAT) and its instance role, then run it again"
    return ReplicatorError(f"Kinesis stream {name} is out of reach ({exc.call or 'Kinesis'})",
                           why=said or type(exc).__name__, detail=detail, code=code,
                           action=with_restarts(note) if outage else note)


def _replicating(args: argparse.Namespace) -> bool:
    """The command is run itself: not --dry-run or --check, which systemd does not start."""
    return (getattr(args, "handler", None) is commands.cmd_run and not getattr(args, "dry_run", False)
            and not getattr(args, "check", False))


class Hangup(KeyboardInterrupt):
    """SIGHUP (the terminal went away: a Session Manager tab closed, an SSH session dropped) or
    SIGTERM (``kill``, a shutdown) ending a person's command (qw15 of the 2026-12-09 CLI
    benchmark). A KeyboardInterrupt, so that every path Ctrl-C takes applies unchanged (a
    question, ``dfr`` alone's re-raise, an admin table's ``stopped: interrupted``, verify's
    report, the watch's end, D8); ``main`` then exits 128 + the signal's number, as a shell
    reports a command a signal ended (129, 143), and writes the activity line and one journal
    record (``journalctl -t dfr``). ``gone``: the terminal went away and no SIGHUP came, found by a
    write to it (``terminal_gone``); it ends as a SIGHUP does."""

    def __init__(self, signum: int, *, gone: bool = False) -> None:
        super().__init__(signum)
        self.signum = signum
        self.gone = gone

    @property
    def what(self) -> str:
        """The activity line's and the screen's words: ``hung up (SIGHUP)``, ``hung up (terminal
        gone)``, ``terminated (SIGTERM)``."""
        if self.gone:
            return "hung up (terminal gone)"
        name = signal.Signals(self.signum).name
        return f"hung up ({name})" if self.signum == signal.SIGHUP else f"terminated ({name})"


HANGUPS = (signal.SIGHUP, signal.SIGTERM)
JOURNAL_IDENT = "dfr"          # journalctl -t dfr: the records of a person's command a signal ended


def _terminal_fd(fd: int) -> bool:
    try:
        return os.isatty(fd)
    except OSError:
        return False


def _to_null(fds: Sequence[int]) -> None:
    """``fds`` pointed at /dev/null: the terminal they were is gone, and a write there would fail
    (EIO) before the activity line is written, or at the exit's flush (exit 120)."""
    if not fds:
        return
    try:
        null = os.open(os.devnull, os.O_WRONLY)
        for fd in fds:
            os.dup2(null, fd)
        os.close(null)
    except OSError:
        pass


class Hangups:
    """SIGHUP and SIGTERM raise ``Hangup`` while a person's command runs: one whose standard
    input or error is a terminal (``catch``). Not for ``run`` itself, whose own handler stops it
    gracefully (``run_cmd.stop_on_signals``), and not without a terminal (the resync's unit, a
    script, a pipe), which keeps the default: the process ends at once. Not for dfr's own
    children either (``DFR_ACTIVITY=off`` or ``DFR_NO_PROMPT=1``: dfr start's checks, the admin
    verbs' runuser children, the wrapper's ``logs --render``), which write no activity line: the
    person's own process writes the one line and the one journal record (A-S7 of batch A's
    review). A signal ignored when the command started (``trap '' HUP``, a wrapper that shields
    it) stays ignored, as CPython keeps an ignored SIGINT (A-S3).

    The first signal ends it: a second SIGHUP is swallowed (a hangup comes twice, the shell's and
    the kernel's, and the activity line is still to be written), but SIGTERM's default is back
    at once, so that a second ``kill`` ends a command whose Ctrl-C path hangs (a target that no
    longer answers; A-S5), except while ``hold`` (main's finally) writes the line. On SIGHUP the
    descriptors that were the terminal are pointed at /dev/null first: the terminal is gone, and
    a write there would fail (EIO) before the line is written. A terminal that went away with no
    SIGHUP (``lost``: ignored when it started) ends the command the same way, found by any write
    to it: standard output and error, where they are the terminal, write through
    ``live_line.TerminalStream`` while the command runs. ``caught`` is the one that came, also
    when the command took it as a Ctrl-C and ended on its own (the watch ends so); ``restore``
    puts the previous handlers and streams back."""

    current: ClassVar[Optional[Hangups]] = None       # the person's command's, while it runs

    def __init__(self) -> None:
        self.fired: list[int] = []
        self.gone = False
        self.handling = False               # the command's handler runs (``handled``)
        self._nulled = False                # the terminal's descriptors at /dev/null
        self._previous: dict[int, Any] = {}
        self._terminals: list[int] = []
        self._streams: Optional[tuple[Any, Any]] = None   # sys.stdout and sys.stderr before the guard

    def catch(self, args: argparse.Namespace) -> None:
        from .prompt import NO_PROMPT_ENV

        if (_replicating(args) or threading.current_thread() is not threading.main_thread()
                or not (_isatty(sys.stdin) or _isatty(sys.stderr))
                or os.environ.get(activity.OFF_ENV) == "off" or os.environ.get(NO_PROMPT_ENV) == "1"):
            return
        self._terminals = [fd for fd in (1, 2) if _terminal_fd(fd)]    # known now: a hung-up tty is no tty
        Hangups.current = self
        if self._terminals:
            from .live_line import TerminalStream

            self._streams = (sys.stdout, sys.stderr)
            if 1 in self._terminals:
                sys.stdout = TerminalStream(sys.stdout)     # type: ignore[assignment]
            if 2 in self._terminals:
                sys.stderr = TerminalStream(sys.stderr)     # type: ignore[assignment]
        for sig in HANGUPS:
            if signal.getsignal(sig) is signal.SIG_IGN:
                continue                    # ignored on purpose by whoever started it: kept so
            self._previous[sig] = signal.signal(sig, self._handler)

    def _handler(self, signum: int, frame: Any) -> None:
        if self.fired and signum == signal.SIGHUP:
            return                          # a second SIGHUP; a second SIGTERM has its default back
        self._end(signum)
        raise Hangup(signum)

    def lost(self) -> Hangup:
        """The terminal went away and no SIGHUP came (``terminal_gone``): the end a SIGHUP's is.
        Its descriptors go to /dev/null the first time it is found gone, also after a SIGTERM
        whose Ctrl-C path is running (which then exits 143, not 120 at the exit's flush)."""
        self._end(signal.SIGHUP, gone=True)
        return Hangup(self.fired[0], gone=self.gone)

    def ending(self, exc: BaseException) -> bool:
        """Whether a write that found the terminal gone (``exc``, through ``TerminalStream``) ends
        the command there: only while its handler runs (``handled``), before any signal, and not
        in a Ctrl-C path (a KeyboardInterrupt in the error's context). Else its text goes nowhere,
        so that a stop under way (its stop screen, the resync's ``stopped: interrupted``) and
        main's report and record are never cut."""
        if not self.handling or self.fired:
            return False
        context = exc.__context__
        while context is not None:
            if isinstance(context, KeyboardInterrupt):
                return False
            context = context.__context__
        return True

    @contextmanager
    def handled(self) -> Iterator[None]:
        """While the command's handler runs (``ending``)."""
        self.handling = True
        try:
            yield
        finally:
            self.handling = False

    def _end(self, signum: int, *, gone: bool = False) -> None:
        first = not self.fired
        if first:
            self.fired.append(signum)
            self.gone = gone
        if signum == signal.SIGHUP and not self._nulled:
            self._nulled = True
            _to_null(self._terminals)
        # Only the main thread may set a handler: after a live line's tick found the terminal gone,
        # a SIGTERM still reaches _handler, which ends the command with it.
        if ((first or signum == signal.SIGTERM) and signal.SIGTERM in self._previous
                and threading.current_thread() is threading.main_thread()):
            signal.signal(signal.SIGTERM, signal.SIG_DFL)

    def caught(self) -> Optional[Hangup]:
        return Hangup(self.fired[0], gone=self.gone) if self.fired else None

    def hold(self) -> None:
        """After a signal, while main's finally writes the activity line and the journal record: a
        SIGTERM is swallowed then too (``restore`` ends it)."""
        if self.fired and signal.SIGTERM in self._previous:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)

    def restore(self) -> None:
        if self._streams is not None:
            # Text a failed write left in a buffer meets the gone terminal here, through the guard
            # (to /dev/null), not at the interpreter's exit, whose failed flush exits 120.
            for stream in (sys.stdout, sys.stderr):
                try:
                    stream.flush()
                except (OSError, ValueError):
                    pass
            sys.stdout, sys.stderr = self._streams
            self._streams = None
        for sig, old in self._previous.items():
            signal.signal(sig, old)
        self._previous.clear()
        if Hangups.current is self:
            Hangups.current = None


def terminal_gone() -> Hangup:
    """The Hangup to raise when a write to the terminal failed with EIO, any write (a live line's,
    or through ``live_line.TerminalStream``): the terminal went away (a Session Manager command
    that timed out, a tab closed under ``sudo``'s use_pty) and no SIGHUP ended the command (it was
    ignored when the command started, or never came). Not a bug in dfr: it ends as a SIGHUP ends
    it (``Hangups.lost``), exit 129, ``hung up (terminal gone)``. Without the person's command's
    handlers (dfr's own children) the Hangup alone."""
    hangups = Hangups.current
    return hangups.lost() if hangups is not None else Hangup(signal.SIGHUP, gone=True)


def journal_hangup(args: argparse.Namespace, hung: Hangup, seconds: float) -> None:
    """One record in the journal (syslog, ident dfr, user facility, warning): the activity log is
    the service's file, and a person who finds a command gone looks in the journal first. No
    /dev/log (off a systemd host) writes nothing. No secret: the command's words only, without
    their values."""
    words = command_words(args)
    text = f"dfr{' ' + words if words else ''}: {hung.what} after {activity.took(seconds)}"
    try:
        import syslog

        syslog.openlog(JOURNAL_IDENT, 0, syslog.LOG_USER)
        syslog.syslog(syslog.LOG_WARNING, text)
        syslog.closelog()
    except Exception:  # noqa: BLE001 - a record, never what decides how the command ends
        pass


def main(argv: Optional[Sequence[str]] = None) -> int:
    from . import prompt

    activity.reset()              # a note, line 1 or kept text of an earlier command in this process is not this one's
    prompt.reset()                # nor a question it asked (what Ctrl-C says)
    words = list(sys.argv[1:] if argv is None else argv)
    # The rehearsal's context (batch D, D12): from the wrapper's DFR_CONTEXT, for the file it gave,
    # before anything is printed (a usage error's next: too).
    given, typed = split_config(words)
    path = given or os.environ.get(commands.CONFIG_ENV) or commands.DEFAULT_CONFIG
    context = runnable.set_context(os.environ.get(runnable.CONTEXT_ENV), path)
    if context is None:
        # The program run with a rehearsal's file next to the service's (an alias of before batch D):
        # its screens name it as the wrapper does, dfr --config NAME …, never a dfr command of the
        # service's file (the review of batch D, D-C3). The words logged stay those typed.
        runnable.set_context(runnable.file_context(path), path)
    args = parse_args(words)
    # The log keeps the words typed, an old name included, and dfr --config NAME as typed.
    activity.words = ["--config", context, *typed] if context else typed
    if args.notice:
        sys.stderr.write(args.notice + "\n")
    refusal = refused_set(args, interactive=prompt.interactive())
    if args.overrides and refusal is None and _leaf(args) is not None and _well_formed(args.overrides):
        sys.stderr.write(set_note(args.overrides) + "\n")
    debug, no_color = args.debug, args.no_color
    calltrace.enable(debug)          # a line per AWS and database call; DFR_DEBUG=1 the same (other5)
    started = time.monotonic()
    crash.begin(command_words(args), commands.config_path(args))     # what a crash file names
    cls = _class(args)
    read_only = cls == "read-only"
    capture = activity.Capture() if _captured(args, cls) else None
    code: int = int(ExitCode.RUNTIME_ERROR)
    error: Optional[str] = None
    traced: Optional[str] = None             # the bug's crash file the error names: the end note's too
    hung: Optional[Hangup] = None
    hangups = Hangups()
    try:
        # The guard on the terminal (Hangups.catch: live_line.TerminalStream) first, the capture's
        # copy over it: the record keeps a text the terminal could no longer take.
        hangups.catch(args)
        if capture is not None:
            capture.start()
        whom = os.environ.get(SUDO_REFUSED_ENV)
        if whom:
            raise sudo_refused(args, whom)
        if refusal is not None:
            raise refusal
        if read_only:
            _enter_read_only(args)
        with hangups.handled():          # a write that finds the terminal gone ends it as a SIGHUP
            code = int(args.handler(args))
        hung = hangups.caught()          # taken as a Ctrl-C by the command itself (the watch's end)
        if hung is not None:
            code, error = 128 + hung.signum, hung.what
        return code
    except ReplicatorError as err:
        # _dfr_meta missing or older after the clone (rollback --dry-run, the admin verbs): not yet,
        # with dfr start; the error's own words (``_dfr_meta does not exist on the target``, the
        # schema numbers) as its why, which format_error keeps off the default screen: --verbose,
        # the --json document, the journal and the record hold it (the 2026-12-07 output review,
        # CRIT-03; G08-verify-not-started). A drop or a teardown recorded in the host's state
        # directory sends to dfr instead: it is no first start.
        # Before both, a target that does not open or has no _dfr_meta after a teardown: what dfr
        # alone says of the teardown (host_state.taken_down), for every command but teardown itself.
        from ..host_state import not_started

        err = _taken_down(err, args) or not_started(err, verbose=True) or err
        if err.kind == "internal" and err.trace is None:
            # A bug raised as an error of its own (a read-only command that reached a write): its
            # crash file too, and the same steps (STYLE rule 32).
            err = crash.bug(err, crash.write(err), write=not read_only, stands=where_it_stands(args))
        if err.kind == "internal":
            err.exit_code = bug_exit(args) or err.exit_code  # type: ignore[assignment]
        _noted(err)
        _report(err, debug=debug, no_color=no_color, args=args)
        code, error, traced = int(err.exit_code), err.what, err.trace
        return code
    except KeyboardInterrupt as exc:
        hung = exc if isinstance(exc, Hangup) else hangups.caught()
        text = interrupted_text(args, cls, terminal=_isatty(sys.stderr),
                                color=color_enabled(sys.stderr, no_color=no_color),
                                stop=STOPPED if hung is None else hung.what)
        try:
            if text:                      # "": the command printed its own stop (prompt.told)
                if not text.startswith("\n"):
                    activity.end_line(sys.stderr)       # a question left open: the stop on its own line
                sys.stderr.write(text + "\n")
        except (OSError, ValueError):     # SIGHUP: a standard error that was no terminal may be gone too
            pass
        if hung is not None:
            code, error = 128 + hung.signum, hung.what
        else:
            code, error = int(ExitCode.INTERRUPTED), "interrupted"
        return code
    except Exception as exc:  # noqa: BLE001 - last-resort handler; the message is redacted
        from ..apply.errors import explain
        from ..source.kinesis import KinesisError

        if isinstance(exc, KinesisError):
            failure = kinesis_failure(exc, run=_replicating(args))
        else:
            # A lost connection, a missing privilege or a file it could not read is not a bug.
            failure = explain(exc) or internal_error(exc, "unexpected internal error: a bug in dfr",
                                                     write=not read_only, stands=where_it_stands(args),
                                                     exit_code=bug_exit(args))
        _noted(failure)
        _report(failure, debug=debug, no_color=no_color, args=args)
        code, error, traced = int(failure.exit_code), failure.what, failure.trace
        return code
    finally:
        hangups.hold()
        # What activity.keep was given while no capture ran goes after the screen; a command not
        # captured keeps none of it (its record is the line).
        kept = activity.kept_text()
        output = capture.stop() + kept if capture is not None else ""
        seconds = time.monotonic() - started
        _record(args, code, error, seconds, output)
        if hung is not None:
            journal_hangup(args, hung, seconds)
        if read_only:
            readonly.print_end_note(sys.stderr, debug=debug, trace=traced)
            readonly.leave()
        hangups.restore()


def _noted(err: ReplicatorError) -> None:
    """A bug's crash file in the command's activity line: ``exit 1 · 0.4s · trace: <path> ·
    error: unexpected internal error: a bug in dfr``."""
    if err.trace:
        activity.note(f"trace: {err.trace}")


def _isatty(stream: Any) -> bool:
    try:
        return bool(stream.isatty())
    except (AttributeError, ValueError):
        return False


STOPPED = "stopped (Ctrl-C)"


def again_commands(args: argparse.Namespace) -> tuple[Command, ...]:
    """The command a cancel or a stop before anything changed offers to run again (``next: [host]
    to go ahead after all, run it again:``): the command's own (``prompt.again``, set by the
    command or its ``Ask.again``), else the words typed (a rehearsal's ``--config NAME`` is put
    back by the screen, ``runnable.shown``; another file's command is the program with it). The
    words typed are main's (``activity.words``); without them (a caller that parsed the words
    itself) the parsed command's own (``command_words``: ``dfr teardown``, never ``dfr`` alone
    for a command that was typed)."""
    from ..host_state import alone
    from . import prompt

    if prompt.again:
        return prompt.again
    words = list(activity.words) or command_words(args).split()
    if words[:1] == ["--config"]:
        words = words[2:]
    path = commands.config_path(args)
    if runnable.CONTEXT is None and os.path.abspath(path) != runnable.HOST_CONFIG:
        return (runnable.program_command(os.path.abspath(path), *words),) if words else (alone(path),)
    return (dfr(*words),) if words else (Command("dfr"),)


def interrupted_text(args: argparse.Namespace, cls: Optional[str], *, terminal: bool, color: bool = False,
                     stop: str = STOPPED) -> str:
    """What Ctrl-C ended (CRIT-01, STYLE rule 8; the 2026-12-18 redesign's phrases): a newline
    first in a terminal (the ``^C`` is still on the question's line), then whether anything
    changed, as line 1 (recorded: ``activity.said``).

    - The command printed its own stop (``prompt.told``: start's ``stopped (Ctrl-C) at …``,
      verify's after its first table, a watch's): nothing ("").
    - status (``--wait``, ``--watch``, a read): ``stopped (Ctrl-C): replication goes on`` when its
      last look saw replication running (``prompt.replication_on``), else ``stopped (Ctrl-C):
      nothing changed``; another read-only command ``stopped (Ctrl-C): nothing changed (it only
      reads)``. After a watch's frame, its verdict stays the record's line 1 and the stop is a note
      (``prompt.record_stop``, G09: ``dfr logs --activity`` reads ``DEGRADED``, not ``stopped``);
      a wait says its verdict only when it ends, so a stopped one reads ``stopped``.
    - verify before its first table: ``stopped (Ctrl-C): nothing compared yet`` and the next: to
      run it again (``again_commands``).
    - At a question not answered with its word (configure's questions and a password's too):
      ``cancelled (Ctrl-C): nothing changed``, one blank line and ``next: [host] to go ahead
      after all, run it again:``.
    - Otherwise (a word typed, ``--yes``, a flag that confirms, or a command that asks nothing)
      ``<stop>: it may have changed something``, and ``dfr`` says where it stands, after one
      blank line (R-D). The command is not named (the user's decision of 2026-12-24): the record's
      row names it, and on the screen it was just typed; one wording for every stop.

    Exit 130 stays. ``stop`` names what ended it otherwise (``Hangup.what``: ``terminated
    (SIGTERM)``): ``terminated (SIGTERM): nothing changed`` where Ctrl-C's says nothing changed,
    and no next:."""
    from ..host_state import alone
    from . import prompt
    from .output import CANCELLED_CTRL_C, RUN_AGAIN, apart, lead as painted, next_block, next_lines

    words = command_words(args)
    lead = "\n" if terminal else ""
    ctrl_c = stop == STOPPED
    leaf = _leaf(args)
    path = leaf.path if leaf is not None else None

    def said(first: str, again: bool = False) -> str:
        activity.said(first)
        lines = [painted(first, color=color, phrases=False)]
        if again and ctrl_c:
            lines += ["", *next_block(RUN_AGAIN, again_commands(args), color=color)]
        return lead + "\n".join(lines)

    if prompt.told:
        return ""
    if cls == "read-only":
        line = (prompt.watch_stopped(replication_on=bool(prompt.replication_on)) if ctrl_c and path == ("status",)
                else f"{stop}: nothing changed (it only reads)")
        if path == ("status",) and prompt.look_said():
            # A watch stopped during a read after a frame (a Ctrl-C, a hang-up): its verdict stays
            # the record's line 1 (``DEGRADED`` in dfr logs --activity, G09), the stop a note.
            prompt.record_stop(line)
            return lead + painted(line, color=color, phrases=False)
        return said(line)
    if path == ("verify",) and ctrl_c:
        # Before its first table (verify prints its own stop after it, prompt.told).
        return said(f"{stop}: nothing compared yet", again=True)
    # rollback --apply confirms itself only where it asks nothing (no terminal, --yes): in a
    # terminal it asks the word first (rank 9 of the 2026-12-09 CLI benchmark), or with its output
    # piped or --json is refused before the checks (re-test batch 1, P-26).
    mode = getattr(args, "mode", None)
    applied = mode == "apply" and not (prompt.interactive() or prompt.piped())
    if words == "rollback" and not prompt.went_on and not prompt.asked and (
            mode in ("rollback", "dry-run") or mode == "apply" and not applied and not getattr(args, "yes", False)):
        # D21 of batch B: rollback alone, its dry run, and --apply in a terminal before its word,
        # stopped during the checks or rollback --wait: nothing is frozen before the word.
        return said(f"{stop} at the checks: nothing changed", again=mode == "rollback")
    confirmed = prompt.went_on or bool(getattr(args, "yes", False)) or applied or cls == "machine"
    if not confirmed and (words == "configure" or prompt.asked):
        # A question not answered with its word (configure writes only after its last one).
        return said(CANCELLED_CTRL_C if ctrl_c else f"{stop}: nothing changed", again=True)
    step = next_lines("see where it stands and what to run", (alone(commands.config_path(args)),), color=color)
    first = f"{stop}: it may have changed something"
    activity.said(first)
    return "\n".join(apart([f"{lead}{first}", *step]))


def _leaf(args: argparse.Namespace) -> Optional[surface.Leaf]:
    try:
        return surface.leaf_of(args)
    except KeyError:              # a parser path the registry lacks: test_surface.py fails on it
        return None


def _class(args: argparse.Namespace) -> Optional[surface.Class]:
    """The command's class as parsed (S1): its registry leaf's, or its form's."""
    from .prompt import interactive

    if _leaf(args) is None:
        return None
    return surface.classify(args, interactive=interactive())


def _enter_read_only(args: argparse.Namespace) -> None:
    """The read-only mode for the rest of the process (S2), once what it would refuse for no
    reason is done: the build's git lookup in a source checkout, which every JSON document's header
    reads (cached once per process)."""
    from .. import version

    try:
        version.build()
    except Exception:  # noqa: BLE001 - the build is a JSON header's field, never what decides the command
        pass
    readonly.enter(command_words(args) or "alone")


def _captured(args: argparse.Namespace, cls: Optional[str]) -> bool:
    """The screen output is captured for the activity log of every command but the views (the
    user's decision 1 of 2026-12-18: the record holds the full rendering, ``dfr logs --activity -n
    1 --output`` reads it): never status's, logs', a shell's (``activity.VIEWS``), run itself's
    (the journal has it; ``run --check`` and ``--reset-crash-limit`` are a person's: kept) or
    set-password's (``activity.NEVER_KEPT``); nor a script ``dfr setup`` prints for the admin
    shell (``--packed``, or into a file or a pipe: a program, not a screen), the row values of
    ``verify --pk --show-values --json`` (the document is written as it is; without --json the
    values are the terminal's only, ``activity.show``, and the record keeps the screen without
    them) or ``admin dlq --raw``'s records. Which of them the log keeps is
    ``activity.keeps_output``'s, once the configuration is read (``_record``). ``cls`` is kept
    for the callers."""
    del cls
    leaf = _leaf(args)
    if leaf is None or leaf.path in activity.VIEWS:
        return False
    person = getattr(args, "reset_crash_limit", False) or getattr(args, "check", False)   # not the service
    if leaf.path in activity.NEVER_KEPT and not (leaf.path == ("run",) and person):
        return False
    if leaf.path == ("setup",) and (getattr(args, "packed", False) or not _isatty(sys.stdout)):
        return False
    if leaf.path == ("verify",) and getattr(args, "show_values", False) and getattr(args, "as_json", False):
        return False
    return not (leaf.path == ("admin", "dlq") and getattr(args, "raw", False))


def _record(args: argparse.Namespace, code: int, error: Optional[str], seconds: float, output: str) -> None:
    """The command's line in the activity log; never what decides how it ends. Reading the log
    (dfr logs --activity) writes no line (S36)."""
    leaf = _leaf(args)
    if leaf is not None and leaf.path == ("logs",) and getattr(args, "activity", False):
        return
    try:
        text = activity.line(activity.words, result=activity.result_text(code, seconds, error)) + "\n"
        if output and leaf is not None and activity.keeps_output(
                leaf.path, reset_crash_limit=bool(getattr(args, "reset_crash_limit", False)),
                check=bool(getattr(args, "check", False))):
            text += activity.output_lines(output)
        activity.write(text)
    except Exception:  # noqa: BLE001 - the log is a record, not part of the command
        pass


if __name__ == "__main__":
    sys.exit(main())
