# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The command surface: every runnable command path ("leaf") with its class, in one registry.

A leaf is **read-only** (it changes nothing: the host's activity line is its only write),
**write** (it changes something, and in a terminal shows what and asks for a word; scripts give
``--yes``) or **machine** (systemd's ``run``). A few leaves change class with their options:
``shell`` writes with ``--write``, ``verify`` only reads with ``--pk``, ``configure`` only prints
with ``--example``, and ``run`` reads with ``--check`` or ``--dry-run``, asks in a terminal and is
the machine's otherwise. ``rollback`` is write in every form: its dry run records an audit row.

The parser, the help, the alias rewrite, ``main``'s guard and the enforcement tests read this
module. The old names (``dfr tables``, ``dfr config add``, ``dfr restart`` ...) are aliases:
``rewrite`` turns their words into the new ones before argparse sees them and returns the one
notice ``main`` prints on stderr. A bare noun (``dfr admin dlq``, ``dfr config``) gets its hidden
listing action from the same rewrite, without a notice: it is not an old name. The hidden words
(``dfr help [CMD ...]``, ``dfr version``) become ``--help`` and ``--version`` there too (S26
holds: no help lists them).

``--set KEY=VALUE`` holds for one command, and the service runs without it: only the leaves that
take it (``Leaf.takes_set``, ``takes_set``) accept and list it; the others refuse it, a change
naming ``dfr config set`` (the benchmark review of 2026-12-09, item 11).

A word that is no command gets one offer, never run (STYLE rule 23; the same review, item 13):
``closest`` ranks an exact word first (an admin action by its last word, ``dfr unfreeze``), then a
word the typed one begins, then the commands that only read, then the similarity; ``OFFERS`` holds
what each word is offered, a destructive leaf through its ``--help``, never ``run``. ``dfr help``
followed by a word that is no command is a topic of the installed docs (``TOPIC``, ``cli.topics``).

This module imports nothing heavier than argparse and difflib.
"""

from __future__ import annotations

import argparse
import difflib
import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, Optional

Class = Literal["read-only", "write", "machine"]

# The admin shell's dfr-fetch and dfr-run carry this version line (# dfr-tools 5); dfr setup's
# preparation form notes it in its activity line, and dfr alone compares the two (S35). 3 since
# the 2026-12-07 hands-on test: the preparation is ./dfr-run prepare, which tools 2 refuse (they
# know it as setup), and dfr-run hands the script its terminal on fd 4 (the live wait line). 4
# since the review of 2026-12-08 (V1, V2): each NAME=value line of dfr-run's values pastes in
# front of ./dfr-run as shown (two group ids in HOST_GROUPS quoted), its heading bold, each value
# colored by whose it is. 5 since the packed transport (benchmark rank 15): dfr-fetch asks every
# script --packed and unpacks it, falling back to plain for a host older than that; with tools 4
# a script past 23,400 bytes is refused plain (setup_cmd.SSM_SAFE). So dfr alone asks an admin
# shell with older tools to write them again before its next command. Tools 5 also take a form they
# do not know (one word of lower-case letters, setup_cmd.FORM_MAX at most, not one of
# setup_cmd.NOT_FETCHED; the host's argparse refuses one it has not): a form a later host adds
# needs no new version (the no-clone spec's Q2, b). 6 since the 2026-12-18 redesign (G04): dfr-run
# and dfr-fetch show the preview, the question, the live line and the end screen, and send the
# steps to ~/dfr-setup/<form>.log; tools 5 ignore the new script's ``#:`` lines and run it as before.
TOOLS_VERSION = 6

# The hidden option the unset alias passes to config set: a key 90-local.yaml does not set is
# nothing to do (exit 0, as unset always did), not the error a typed KEY= is.
IF_SET = "--if-set"


@dataclass(frozen=True)
class Leaf:
    """One runnable command path and what it may do."""

    path: tuple[str, ...]               # () for dfr alone; ("status",) ("config", "set") ("admin", "dlq")
    cls: Class                          # its class without the options that change it (classify)
    help: str                           # one line, at most 66 columns (the help's text column)
    root: bool = False                  # the wrapper runs it as root
    word: Optional[str] = None          # the word a terminal types before it writes
    # Without a terminal and without --yes: the preview, nothing changed, exit 2 for every write
    # (the benchmark review of 2026-12-09, rank 10: S5 gave teardown and the older admin previews 0,
    # which SSM shows as Success and an && chain passes). Declined at the question stays 0.
    previewed_exit: int = 2
    reads: str = ""                     # what it reads (read-only) or changes (write)
    # It takes --set KEY=VALUE: this command only, the service runs without it. The commands that
    # only read, and rollback for its dry run (``takes_set``); a change refuses it (dfr config set).
    takes_set: bool = True

    @property
    def name(self) -> str:
        """``dfr admin dlq``: the leaf as typed."""
        return " ".join(["dfr", *self.path])


def _read(path: tuple[str, ...], help: str, reads: str, *, takes_set: bool = True) -> Leaf:
    return Leaf(path, "read-only", help, reads=reads, takes_set=takes_set)


def _write(path: tuple[str, ...], help: str, reads: str, *, word: Optional[str] = "yes", root: bool = False,
           previewed_exit: int = 2, takes_set: bool = False) -> Leaf:
    return Leaf(path, "write", help, root=root, word=word, previewed_exit=previewed_exit, reads=reads,
                takes_set=takes_set)


LEAVES: tuple[Leaf, ...] = (
    # Operator commands.
    _read((), "Say what to do next on this host; changes nothing.",
          "the configuration, the unit, the state directory's records, the activity log, _dfr_meta, "
          "the Kinesis stream and the CDC stream"),
    _read(("status",), "Is it safe to roll back now? --watch follows it.",
          "_dfr_meta, the unit; --tables: the cached DSQL catalog and the live target catalog"),
    _read(("check",), "Would replication start now? init's checks too.",
          "everything init reads, and the replicator's start judgement on the stored state"),
    # The journal is the service's, and dfr config shows the files as the service reads them: no
    # --set for either (the wrapper's journal view takes none).
    _read(("logs",), "The service's log (-f, --errors); --activity: who ran what.",
          "the journal of both units (the wrapper runs journalctl); --activity: the activity log",
          takes_set=False),
    _read(("config",), "The configuration as the replicator reads it, checked.",
          "config.yaml, config.d/*.yaml, the env file's DFR__ variables; --file: a candidate on stdin",
          takes_set=False),
    # Reads by default, not enforced (other16 of the 2026-12-09 CLI benchmark): a SET or \! can
    # change the target or read the service's files, so a shell is an operator's command. The
    # plan's longer line passed a leaf's 66 columns.
    # --write asks nothing since the 2026-12-18 redesign (G12), in a terminal or without one: typed
    # with it, it is the operator's choice; --yes is kept for scripts and changes nothing.
    Leaf(("shell",), "read-only", "SQL on the target or DSQL; reads (not enforced) unless --write.",
         word=None,
         reads="the target or DSQL through psql or mysql opened with read-only session settings; "
               "--write: whatever the operator types"),
    _write(("configure",), "Write the configuration from a few questions.",
           "config.yaml (a new file) or config.d/90-local.yaml, and the env file's password; "
           "--rehearsal: NAME.yaml (a new file) from config.yaml; --example only prints", root=True),
    _write(("config", "set"), "Change values: KEY=VALUE, KEY+=ITEM, KEY-=ITEM, KEY= takes it out.",
           "config.d/90-local.yaml (--by setup-clone: config.d/50-clone.yaml)", root=True),
    _write(("config", "set-password"), "Store a password in the service's env file.",
           "one variable of the env file; the password typed twice, never from a pipe", word=None, root=True),
    _write(("init",), "Check everything and prepare the target.",
           "the DSQL canary table, _dfr_meta (created or migrated, and its records), the GRANTs on "
           "_dfr_meta, the MySQL triggers of replicated tables (saved, then dropped)"),
    _write(("start",), "Prepare if needed, check, then start (or restart) it.",
           "what init changes when it joins; the crash-loop stop (cleared); the unit: enable --now, "
           "or a restart of a running unit", root=True),
    _write(("stop",), "Stop replication (--disable: also at boot).",
           "the unit: stop; --disable: disable --now", root=True),
    # verify asks nothing since the 2026-12-18 redesign (G08), in a terminal or without one, and
    # never previews (no exit 2): it only reads both sides and records the result; --yes is kept
    # for scripts and changes nothing. Its previewed_exit is the default, read by no one.
    _write(("verify",), "Compare tables with DSQL now; records the result.",
           "_dfr_meta.verify_log (--pk: nothing, it only reads)", word=None),
    # In a terminal rollback asks the reason and one word (rollback, or force while a check fails:
    # decision 3 of 2026-12-18), --verify compares without asking, and the dry run asks nothing:
    # the leaf has no single word.
    # --set: its dry run only (takes_set); --apply, --verify and the terminal's flow refuse it.
    _write(("rollback",), "Roll back to the target; --dry-run rehearses it.",
           "the freeze, sequences, triggers, cutback_log; the dry run: one dry_run row of cutback_log; "
           "--verify: verify_log", word=None, takes_set=True),
    _write(("teardown",), "Take the fallback down: the host, then AWS.",
           "the unit, _dfr_meta, the DSQL canary, teardown.json, the drop marker",
           word="teardown", root=True),
    # Admin commands.
    _write(("admin", "resync"), "Make tables equal to DSQL (overwrites the target).",
           "the target's rows of the tables named (replaced with DSQL's; rows DSQL lacks deleted)",
           root=True),
    _read(("admin", "checkpoint"), "The shards' checkpoints; reset, replay.", "_dfr_meta's checkpoints"),
    _write(("admin", "checkpoint", "reset"), "Move the shards' checkpoints.",
           "_dfr_meta's checkpoints (and the stream identity with --accept-stream-replaced)"),
    _write(("admin", "checkpoint", "replay"), "Re-apply a range from Kinesis; checkpoints stay.",
           "the target's rows the records touch"),
    _write(("admin", "mapping", "refresh"), "Read both catalogs again now.",
           "_dfr_meta's catalog caches and the published mapping"),
    _read(("admin", "mapping", "export"), "Print the mapping as configuration overrides.",
          "_dfr_meta's catalog caches"),
    _read(("admin", "dlq"), "The dead letters; replay, purge.", "_dfr_meta's dead letters"),
    _write(("admin", "dlq", "replay"), "Re-apply dead letters through the normal path.",
           "the target's rows and the dead letters' state"),
    # The word is purge (batch B's D18): it deletes changes the target never got.
    _write(("admin", "dlq", "purge"), "Delete dead letters.",
           "_dfr_meta's dead letters, and for pending ones the purge record (status_cache dlq_purges)",
           word="purge"),
    _write(("admin", "state", "unfreeze"), "Lift the rollback freeze.", "_dfr_meta's freeze record"),
    _write(("admin", "state", "reset"), "Delete all replication state.", "_dfr_meta's replication state"),
    _write(("admin", "state", "drop"), "Drop _dfr_meta and the DSQL canary.",
           "_dfr_meta, the DSQL canary, state-dropped.json"),
    _read(("admin", "transactions"), "Incomplete transactions; ack.", "_dfr_meta's transaction ledger"),
    _write(("admin", "transactions", "ack"), "Acknowledge an incomplete transaction.",
           "_dfr_meta's transaction ledger"),
    # Machine commands: setup prints, run is systemd's service. setup refuses --set: the admin
    # shell gets its script from the host again, without it.
    _read(("setup",), "Print an admin-shell script (dfr-run gets it).",
          "the configuration, instance metadata, teardown.json; prints, runs nothing", takes_set=False),
    Leaf(("run",), "machine", "The service itself (systemd); --check, --dry-run.", word="yes",
         reads="the target's rows, _dfr_meta, the Kinesis checkpoints; --check, --dry-run: nothing"),
)

_BY_PATH: dict[tuple[str, ...], Leaf] = {leaf.path: leaf for leaf in LEAVES}


# --------------------------------------------------------------------------- the namespace's leaf

# The parser's hidden listing actions of the bare nouns, and the old parser's paths: the same leaf.
_SAME_LEAF: dict[tuple[str, ...], tuple[str, ...]] = {
    ("admin", "dlq", "list"): ("admin", "dlq"),
    ("admin", "checkpoint", "show"): ("admin", "checkpoint"),
    ("admin", "transactions", "show"): ("admin", "transactions"),
    ("config", "view"): ("config",),
    ("config", "check"): ("config",),
    ("config", "show"): ("config",),
    ("config", "add"): ("config", "set"),
    ("config", "remove"): ("config", "set"),
    ("config", "unset"): ("config", "set"),
    ("password", "set"): ("config", "set-password"),
    ("tables",): ("status",),
    ("activity",): ("logs",),
    ("restart",): ("start",),
    ("disable",): ("stop",),
    ("service", "start"): ("start",),
    ("service", "restart"): ("start",),
    ("service", "stop"): ("stop",),
    ("service", "disable"): ("stop",),
}
# The namespace's attributes that hold the path's words after the command, in order.
_PATH_ATTRIBUTES = ("config_action", "password_action", "admin_group", "admin_action", "verb")


def path_of(args: argparse.Namespace) -> tuple[str, ...]:
    """The words of the command path argparse parsed (``()`` for dfr alone)."""
    command = getattr(args, "command", None)
    if not command:
        return ()
    words = [command]
    for name in _PATH_ATTRIBUTES:
        value = getattr(args, name, None)
        if isinstance(value, str) and value:
            words.append(value)
    return tuple(words)


def find(path: Sequence[str]) -> Leaf:
    """The leaf of a command path: the new words, a bare noun's hidden action (``admin dlq list``)
    or an old parser's path (``tables``, ``config add``); KeyError when it is no leaf."""
    words = tuple(path)
    return _BY_PATH[_SAME_LEAF.get(words, words)]


def leaf_of(args: argparse.Namespace) -> Leaf:
    """The registry leaf of a parsed command; KeyError for a path that is no leaf."""
    return find(path_of(args))


def classify(args: argparse.Namespace, *, interactive: bool,
             environ: Optional[Mapping[str, str]] = None) -> Class:
    """The class of this command as parsed: its leaf's, or the form's for the conditional leaves.

    ``shell`` writes with ``--write``; ``verify`` only reads with ``--pk``; ``configure --example``
    only prints; ``run`` reads with ``--check`` or ``--dry-run``, writes with
    ``--reset-crash-limit`` (it clears the crash-loop stop) and when ``interactive`` (stdin and
    stdout terminals, prompts allowed) outside systemd (no ``INVOCATION_ID``), and is the machine's
    otherwise. ``rollback`` is write in every form."""
    leaf = leaf_of(args)
    environ = os.environ if environ is None else environ
    if leaf.path == ("shell",):
        return "write" if getattr(args, "write", False) else "read-only"
    if leaf.path == ("verify",):
        return "read-only" if getattr(args, "pk", None) else "write"
    if leaf.path == ("configure",):
        return "read-only" if getattr(args, "example", False) else "write"
    if leaf.path == ("run",):
        if getattr(args, "check", False) or getattr(args, "dry_run", False):
            return "read-only"
        if getattr(args, "reset_crash_limit", False):
            return "write"
        return "write" if interactive and not environ.get("INVOCATION_ID") else "machine"
    return leaf.cls


def takes_set(args: argparse.Namespace, *, interactive: bool) -> bool:
    """Whether this command as parsed takes ``--set``: its leaf's ``takes_set``, but rollback only
    for its dry run: not with ``--apply`` or ``--verify``, nor alone when ``interactive``, where it
    asks and then rolls back (D36). A value for one command must never pass a gate the service's
    configuration keeps shut (the lag threshold): ``--force`` with its word does that, recorded."""
    leaf = leaf_of(args)
    if leaf.path == ("rollback",):
        mode = getattr(args, "mode", None)
        return not (mode == "apply" or getattr(args, "verify", False) or (mode == "rollback" and interactive))
    return leaf.takes_set


def set_taken(path: Sequence[str]) -> bool:
    """Whether the parser of ``path`` lists ``--set``: a leaf that takes it, a group one of whose
    commands does (``admin``, ``admin dlq``; not ``config`` nor ``admin state``)."""
    path = tuple(path)
    return any(leaf.takes_set for leaf in LEAVES if leaf.path[:len(path)] == path)


# --------------------------------------------------------------------------- the old names

@dataclass(frozen=True)
class Alias:
    """An old name, or a machine's word (no notice: ``dfr service VERB``): its path, the new one,
    the notice, and how the words after the path change."""

    old: tuple[str, ...]                # ("config", "add")
    new: tuple[str, ...]                # ("config", "set")
    notice: str                         # the stderr line; "" for a machine's alias (dfr service VERB)
    words: Callable[[list[str]], list[str]]   # the words after the path -> the new words
    # Whether it applies to these words after the path (None: always). Two aliases of one path
    # differ in it: config check, and config check FILE.
    when: Optional[Callable[[list[str]], bool]] = None


# Options of every level of the parser: they may stand between the words of a path.
_COMMON_FLAGS = frozenset(["--debug", "--no-color"])
_HELP = frozenset(["-h", "--help"])
# The options whose value is the next word, in the words aliases rewrite.
_TAKES_VALUE = frozenset(["--set", "--label", "--last", "--table", "--by"])


def _positionals(words: Sequence[str]) -> list[int]:
    """The positions of the words that are neither options nor an option's value."""
    found: list[int] = []
    i = 0
    while i < len(words):
        word = words[i]
        if word.startswith("-") and word != "-":
            i += 2 if word in _TAKES_VALUE else 1
            continue
        found.append(i)
        i += 1
    return found


def _same(words: list[str]) -> list[str]:
    return list(words)


def _tables(words: list[str]) -> list[str]:
    """``tables [--all] [--table T] [--json]`` -> ``--tables [T] [--verbose] [--json]``."""
    table: Optional[str] = None
    rest: list[str] = []
    i = 0
    while i < len(words):
        word = words[i]
        if word == "--table" and i + 1 < len(words):
            table, i = words[i + 1], i + 2
            continue
        if word.startswith("--table="):
            table = word.partition("=")[2]
        elif word == "--all":
            rest.append("--verbose")
        else:
            rest.append(word)
        i += 1
    return ["--tables", *([table] if table else []), *rest]


def _activity(words: list[str]) -> list[str]:
    """``activity [--last N] [--output]`` -> ``--activity [-n N] [--output]``."""
    rest: list[str] = []
    for word in words:
        if word == "--last":
            rest.append("-n")
        elif word.startswith("--last="):
            rest += ["-n", word.partition("=")[2]]
        else:
            rest.append(word)
    return ["--activity", *rest]


def _assignments(operator: str) -> Callable[[list[str]], list[str]]:
    """``KEY=ITEM`` -> ``KEY+=ITEM`` (add) or ``KEY-=ITEM`` (remove), for every assignment."""
    def change(words: list[str]) -> list[str]:
        out = list(words)
        for i in _positionals(words):
            key, equals, item = words[i].partition("=")
            if equals and key and not key.endswith(operator):
                out[i] = f"{key}{operator}={item}"
        return out
    return change


def _unset(words: list[str]) -> list[str]:
    """``KEY …`` -> ``--if-set KEY= …``."""
    out = list(words)
    for i in _positionals(words):
        if "=" not in words[i]:
            out[i] = words[i] + "="
    return [IF_SET, *out]


def _has_file(words: list[str]) -> bool:
    return bool(_positionals(words))


def _with_file(words: list[str]) -> list[str]:
    """``check FILE [--label PATH] …`` -> ``--file FILE [--label PATH] …``."""
    first = _positionals(words)[0]
    return ["--file", words[first], *words[:first], *words[first + 1:]]


def _has_reset_crash_limit(words: list[str]) -> bool:
    return "--reset-crash-limit" in words


ALIASES: tuple[Alias, ...] = (
    Alias(("tables",), ("status",), "note: dfr tables is now dfr status --tables", _tables),
    Alias(("activity",), ("logs",), "note: dfr activity is now dfr logs --activity", _activity),
    Alias(("password", "set"), ("config", "set-password"),
          "note: dfr password set is now dfr config set-password", _same),
    Alias(("config", "check"), ("config",), "note: dfr config check FILE is now dfr config --file FILE",
          _with_file, when=_has_file),
    Alias(("config", "check"), ("config",), "note: dfr config check is now dfr config", _same),
    Alias(("config", "show"), ("config",), "note: dfr config show is now dfr config", _same),
    Alias(("config", "add"), ("config", "set"),
          "note: dfr config add KEY=ITEM is now dfr config set KEY+=ITEM", _assignments("+")),
    Alias(("config", "remove"), ("config", "set"),
          "note: dfr config remove KEY=ITEM is now dfr config set KEY-=ITEM", _assignments("-")),
    Alias(("config", "unset"), ("config", "set"), "note: dfr config unset KEY is now dfr config set KEY=",
          _unset),
    Alias(("disable",), ("stop",), "note: dfr disable is now dfr stop --disable", lambda w: ["--disable", *w]),
    Alias(("restart",), ("start",), "note: dfr restart is now dfr start (it restarts replication if it is on)",
          _same),
    Alias(("admin", "dlq", "list"), ("admin", "dlq"), "note: dfr admin dlq list is now dfr admin dlq", _same),
    Alias(("admin", "checkpoint", "show"), ("admin", "checkpoint"),
          "note: dfr admin checkpoint show is now dfr admin checkpoint", _same),
    Alias(("admin", "transactions", "show"), ("admin", "transactions"),
          "note: dfr admin transactions show is now dfr admin transactions", _same),
    Alias(("run",), ("run",), "note: dfr start clears the restart stop itself now", _same,
          when=_has_reset_crash_limit),
    # The preparation's form before the 2026-12-07 hands-on test (runnable.FETCH_FORMS); dfr setup
    # alone prints it as before.
    Alias(("setup", "aws"), ("setup",), "note: dfr setup aws is now dfr setup prepare",
          lambda w: ["prepare", *w]),
    # The machine's: dfr service VERB was the wrapper's, as root. No notice. dfr setup tools, the
    # tools-only block's words since tools 5 (runnable.TOOLS_WORDS), was one too, for dfr setup
    # --tools-only; since batch C it is a form of dfr setup's own, in its help (benchmark rank 7
    # (a)): main's parser takes it, and commands.cmd_setup reads it as --tools-only does.
    Alias(("service", "start"), ("start",), "", _same),
    Alias(("service", "restart"), ("start",), "", _same),
    Alias(("service", "stop"), ("stop",), "", _same),
    Alias(("service", "disable"), ("stop",), "", lambda w: ["--disable", *w]),
)

# The one notice of §2.4 that is no rewrite: dfr run --check typed without --json, with stderr a
# terminal, prints it itself (S40). It names no old name: the D108 checks flag dfr run --check apart.
RUN_CHECK_NOTICE = "note: dfr check runs this and init's checks"

# The bare nouns and the hidden action each gets: a listing, or config's view.
BARE_NOUNS: dict[tuple[str, ...], str] = {("admin", "dlq"): "list", ("admin", "checkpoint"): "show",
                                          ("admin", "transactions"): "show", ("config",): "view"}
# The words after a bare noun that name one of its actions (the old ones included): no insertion.
_VERBS_OF: dict[tuple[str, ...], frozenset[str]] = {
    ("admin", "dlq"): frozenset(["list", "replay", "purge"]),
    ("admin", "checkpoint"): frozenset(["show", "reset", "replay"]),
    ("admin", "transactions"): frozenset(["show", "ack"]),
    ("config",): frozenset(["view", "set", "set-password", "check", "show", "add", "remove", "unset"]),
}


def _skip_common(words: Sequence[str], i: int) -> int:
    """The position of the first word from ``i`` that is not an option every level takes."""
    while i < len(words):
        word = words[i]
        if word in _COMMON_FLAGS or word.startswith("--set="):
            i += 1
        elif word == "--set":
            i += 2
        else:
            break
    return i


def _command_start(words: Sequence[str]) -> int:
    """The position of the command's first word: after the root's options (``--set`` takes a value)."""
    i = 0
    while i < len(words) and words[i].startswith("-"):
        i += 2 if words[i] == "--set" else 1
    return i


def _path_positions(words: Sequence[str], start: int, length: int) -> list[int]:
    """Up to ``length`` positions of path words from ``start``, the common options between them skipped."""
    positions: list[int] = []
    i = start
    while i < len(words) and len(positions) < length:
        if positions:
            i = _skip_common(words, i)
            if i >= len(words) or words[i].startswith("-"):
                break
        positions.append(i)
        i += 1
    return positions


def _apply_alias(words: list[str], start: int) -> tuple[list[str], Optional[Alias]]:
    for alias in sorted(ALIASES, key=lambda a: -len(a.old)):
        positions = _path_positions(words, start, len(alias.old))
        if tuple(words[p] for p in positions) != alias.old:
            continue
        end = positions[-1] + 1
        between = [words[p] for p in range(positions[0], end) if p not in positions]
        rest = words[end:]
        if alias.when is not None and not alias.when(rest):
            continue
        return [*words[:start], *alias.new, *between, *alias.words(rest)], alias
    return words, None


def _insert_bare_action(words: list[str], start: int) -> list[str]:
    for noun, action in BARE_NOUNS.items():
        positions = _path_positions(words, start, len(noun))
        if tuple(words[p] for p in positions) != noun:
            continue
        after = _skip_common(words, positions[-1] + 1)
        following = words[after] if after < len(words) else None
        if following in _VERBS_OF[noun] or following in _HELP:
            return words
        at = positions[-1] + 1
        return [*words[:at], action, *words[at:]]
    return words


# Words that work and are listed nowhere (S26 holds: dfr --help names neither): dfr help [CMD ...]
# is that command's --help, dfr version is --version, as docker, kubectl and git take them.
HIDDEN_WORDS = ("help", "version")
# dfr help TOPIC, when TOPIC names no command (other35 and rank13-M of the 2026-12-09 CLI
# benchmark): the root's hidden option that shows a section of the installed docs (cli.topics).
TOPIC = "--topic"


def _hidden_word(words: list[str], start: int) -> list[str]:
    """``help [CMD ...]`` -> ``[CMD ...] --help``; ``version`` -> ``--version``. The root's options
    before the word stay where they are.

    ``help`` followed by a word that is no command, no option and no hidden word (``help 'Create
    the clone'``, ``help no_clone``, ``help m``) is a topic: ``--topic`` with the words that are no
    option joined by a space (``help Create the clone`` reads as the quoted title), the options
    kept before it."""
    if start >= len(words) or words[start] not in HIDDEN_WORDS:
        return words
    if words[start] == "version":
        return [*words[:start], "--version", *words[start + 1:]]
    rest = words[start + 1:]
    at = _skip_common(rest, 0)
    following = rest[at] if at < len(rest) else None
    if following is None or following.startswith("-") or (following,) in _PATHS or following in HIDDEN_WORDS:
        return [*words[:start], *rest, "--help"]
    options: list[str] = []
    topic: list[str] = []
    items = iter(rest)
    for word in items:
        if word == "--set":
            options += [word, *[value for value in (next(items, None),) if value is not None]]
        elif word.startswith("-"):
            options.append(word)
        else:
            topic.append(word)
    return [*words[:start], *options, TOPIC, " ".join(topic)]


def rewrite(words: Sequence[str]) -> tuple[list[str], Optional[str]]:
    """The words after split_config(): (what argparse parses, the notice or None).

    An alias gets its new words and its notice; a bare noun its hidden action and no notice. A
    bare noun followed by ``-h`` or ``--help`` is left alone (the group's help lists its actions).
    ``--drill`` maps to nothing: it is the usage error the parser reports. A hidden word first
    (``help status``, ``version``) is that command's ``--help``, or ``--version``."""
    result = list(words)
    start = _command_start(result)
    result = _hidden_word(result, start)
    result, alias = _apply_alias(result, start)
    result = _insert_bare_action(result, start)
    return result, (alias.notice or None) if alias else None


# --------------------------------------------------------------------------- what reads the terminal

# Every path a word list may name: the leaves' and the old parser's (``_SAME_LEAF``), and each of
# their beginnings (``admin``, ``admin state``).
_PATHS = frozenset(path[:i] for path in (*_BY_PATH, *_SAME_LEAF) for i in range(len(path) + 1))
# The options of psql and mysql that give the SQL or a file to run (dfr shell passes them on): with
# one, the client runs it and exits; without, it is a session on the terminal.
_SQL_GIVEN = ("-c", "--command", "-e", "--execute", "-f", "--file")


def _leaf_words(words: Sequence[str]) -> tuple[Optional[Leaf], list[str], set[str]]:
    """The leaf ``dfr <words>`` names after ``rewrite`` (None: no leaf), the words after its path,
    and the options given (their names, without a value after ``=``)."""
    new, _ = rewrite(words)
    path: tuple[str, ...] = ()
    i = _command_start(new)
    while True:
        i = _skip_common(new, i)
        if i >= len(new) or new[i].startswith("-") or (*path, new[i]) not in _PATHS:
            break
        path, i = (*path, new[i]), i + 1
    given = {word.split("=", 1)[0] for word in new if word.startswith("-")}
    try:
        return find(path), new[i:], given
    except KeyError:
        return None, new[i:], given


def holds_terminal(words: Sequence[str], *, piped: bool = False) -> bool:
    """Whether ``dfr <words>``, typed in a terminal as printed, reads it before it is done, or holds
    it until Ctrl-C: what a person pasted after it in the same block becomes its answer or its keys
    (``runnable.asks``: a command that asks is the last line of its copy block).

    A write leaf asks its word (``Leaf.word``) unless ``--yes``; ``config set-password`` reads the
    password whatever is given, and ``configure`` its questions unless ``--example``. Of the
    conditional leaves: ``verify`` asks nothing (G08); ``rollback --dry-run`` asks nothing in any
    form (``--verify`` compares without asking: decision 3 of 2026-12-18, G10), ``rollback
    --apply`` asks unless ``--yes`` or ``--json`` (in a terminal it shows the checks and asks one
    word: rank 9 of the 2026-12-09 CLI benchmark), and ``rollback`` alone is the terminal's flow,
    which asks the reason and the word; ``run`` holds the terminal (the service in the
    foreground) unless ``--check`` or ``--dry-run``, and ``--reset-crash-limit`` asks unless
    ``--yes``; ``shell`` is a session of psql or mysql on the terminal unless SQL or a file to run
    is given (``-c``, ``-f``, as the client takes them); ``--write`` asks nothing (G12). Of the
    read-only ones, ``logs`` pages through less (the wrapper's; not with ``--no-pager`` or
    ``--activity``, nor ``piped``, its output into a pipe) and follows until Ctrl-C with ``-f``;
    ``status --watch`` redraws until Ctrl-C (``status --wait`` ends by itself, when every table is
    verified or at its timeout: D13 of batch B, G07), and ``rollback --wait`` is the terminal's
    flow, which asks after its wait. ``--help`` and ``--version`` read nothing, and words that
    name no command neither; ``dfr help TOPIC`` shows a section in a pager (``cli.topics``),
    unless ``piped``."""
    leaf, rest, given = _leaf_words(words)
    if TOPIC in given:
        return not piped                # dfr help TOPIC: a section in the pager (cli.topics), on a terminal
    if leaf is None or given & _HELP or "--version" in given:
        return False
    if leaf.path == ("logs",):
        if "--activity" in given:
            return False
        return bool(given & {"-f", "--follow"}) or not piped and "--no-pager" not in given
    if leaf.path == ("status",):
        return "--watch" in given
    if leaf.path == ("shell",):
        session = not any(word in _SQL_GIVEN or word.startswith(("--command=", "--execute=", "--file="))
                          or (word[:2] in ("-c", "-e", "-f") and len(word) > 2) for word in rest)
        return session
    if leaf.path == ("run",):
        if given & {"--check", "--dry-run"}:
            return False
        return "--yes" not in given if "--reset-crash-limit" in given else True
    if leaf.path == ("rollback",):
        if "--dry-run" in given:
            return False                # it asks nothing, --verify included (G10)
        if "--apply" in given:
            return not given & {"--yes", "--json"}
        return True
    if leaf.path == ("verify",):
        return False                    # it asks nothing (G08)
    if leaf.path == ("configure",):
        return "--example" not in given
    if leaf.path == ("config", "set-password"):
        return True
    return leaf.cls == "write" and "--yes" not in given


# --------------------------------------------------------------------------- typos (STYLE rule 23)

# The old names a word close to one is offered as their new words (main.OLD_COMMANDS reads it);
# service is the machine's: never offered.
OLD_NAMES: dict[str, Optional[tuple[str, ...]]] = {
    "tables": ("status", "--tables"), "activity": ("logs", "--activity"), "password": ("config", "set-password"),
    "restart": ("start",), "disable": ("stop", "--disable"), "service": None}
# Offered through their --help, never as a line to paste: the teardown and the runbook's changes
# (every write under admin), and the commands that need a value before they run.
_THROUGH_HELP = frozenset({("teardown",), ("shell",), ("config", "set"), ("config", "set-password")})
# Never offered: systemd's run (a person runs dfr check, or dfr run --dry-run named in why:).
_NEVER_OFFERED = frozenset({"run", "service"})
# A word offered is this close to the one typed, or begins with it (difflib's ratio). 0.7, not
# 0.6: at 0.6 a short action matched a long word that holds it (cutback offered ack), and D106
# keeps snapshot and cutback unmapped.
CLOSE = 0.7


@dataclass(frozen=True)
class Offer:
    """What a word that is no command is offered: printed under next:, never run (STYLE rule 23)."""

    word: str                           # the word it answers: a command, an admin action, an intent
    words: tuple[str, ...]              # dfr's words of the command offered (its --help apart)
    help: str                           # the command's one line (the leaf's, or the group's)
    changes: bool                       # the command changes something (a write leaf, or a group of them)
    via_help: bool = False              # offered as ``<words> --help``: destructive, or it needs a value
    intent: bool = False                # a word that names an intent (dryrun), not a command
    also: tuple[str, ...] = ()          # an intent's other command, named in why: with ``also_says``
    also_says: str = ""

    @property
    def offered(self) -> tuple[str, ...]:
        """dfr's words as offered: the command, or its --help."""
        return (*self.words, "--help") if self.via_help else self.words

    @property
    def label(self) -> str:
        """How why: names it among the other close words: ``start``, ``admin state reset``."""
        return self.word if self.intent else " ".join(self.words)


def _offer(word: str, path: tuple[str, ...], words: Optional[tuple[str, ...]] = None) -> Offer:
    leaf = find(path)
    through = path in _THROUGH_HELP or (path[:1] == ("admin",) and leaf.cls == "write")
    return Offer(word, words or path, leaf.help, leaf.cls == "write", through)


def _groups() -> dict[str, list[Leaf]]:
    """admin's groups and their leaves, in the registry's order."""
    found: dict[str, list[Leaf]] = {}
    for leaf in LEAVES:
        if leaf.path[:1] == ("admin",):
            found.setdefault(leaf.path[1], []).append(leaf)
    return found


def _group_offer(group: str, leaves: Sequence[Leaf]) -> Offer:
    """``dfr admin dlq`` (its listing), ``dfr admin resync --help`` (the group is the command), or
    ``dfr admin state --help`` (a group without a listing)."""
    path = ("admin", group)
    if path in _BY_PATH:
        return _offer(group, path)
    actions = [leaf.path[2] for leaf in leaves]
    return Offer(group, path, f"{', '.join(actions)}.", all(leaf.cls == "write" for leaf in leaves), True)


def _admin_offers() -> tuple[Offer, ...]:
    """admin's groups by their name, and its actions by their last word (``unfreeze`` is dfr admin
    state unfreeze; ``reset`` two actions)."""
    found: list[Offer] = []
    for group, leaves in _groups().items():
        found.append(_group_offer(group, leaves))
        found += [_offer(leaf.path[2], leaf.path) for leaf in leaves if len(leaf.path) == 3]
    return tuple(found)


# The intents, in the _Gone style: offered, never run. help and version are hidden words that
# work (HIDDEN_WORDS); a word close to one gets its option. dryrun is the rollback's rehearsal,
# and run's names it in why:.
INTENTS: tuple[Offer, ...] = (
    Offer("help", ("--help",), "The commands of a normal day.", False, intent=True),
    Offer("version", ("--version",), "The version and the build's commit.", False, intent=True),
    *(Offer(word, ("rollback", "--dry-run"), "Rehearse the rollback.", False, intent=True,
            also=("run", "--dry-run"), also_says="reads real CDC records and writes nothing")
      for word in ("dryrun", "dry-run")),
)


def _top_offers() -> tuple[Offer, ...]:
    commands = [_offer(leaf.path[0], leaf.path) for leaf in LEAVES
                if len(leaf.path) == 1 and leaf.path[0] not in _NEVER_OFFERED]
    old = [_offer(name, tuple(w for w in new if not w.startswith("-")), new) for name, new in OLD_NAMES.items()
           if new is not None]
    admin = Offer("admin", ("admin",), "Runbook commands.", False, True)
    return (*commands, *old, admin, *_admin_offers(), *INTENTS)


OFFERS: tuple[Offer, ...] = _top_offers()
ADMIN_OFFERS: tuple[Offer, ...] = _admin_offers()


def action_offers(group: tuple[str, ...]) -> tuple[Offer, ...]:
    """The actions of a group (``("admin", "state")``, ``("config",)``) by their word."""
    return tuple(_offer(leaf.path[-1], leaf.path) for leaf in LEAVES
                 if len(leaf.path) == len(group) + 1 and leaf.path[:len(group)] == group)


@dataclass(frozen=True)
class Match:
    """The offer for a word: the word it matched, its offers (an admin action in more than one
    group has several), whether the word was exact, and the other close words (one offer each,
    best first) that why: names."""

    word: str
    offers: tuple[Offer, ...]
    exact: bool
    others: tuple[Offer, ...] = ()

    @property
    def changes(self) -> bool:
        return any(offer.changes for offer in self.offers)


def normal(word: str) -> str:
    """A word as it is matched: lower case, ``_`` as ``-`` (``--dry_run`` is ``--dry-run``)."""
    return word.lower().replace("_", "-")


def closest(typed: str, offers: Sequence[Offer], *, others: int = 3) -> Optional[Match]:
    """The offer for ``typed`` among ``offers``, or None when no word is close.

    An exact word first. Otherwise every word that begins with the one typed (2 letters or more)
    or is ``CLOSE`` to it, ranked: a word the typed one begins first, then the commands that only
    read (the leaves' class), then the similarity. Never an autocorrection: the caller prints it."""
    word = normal(typed)
    by_word: dict[str, list[Offer]] = {}
    for offer in offers:
        by_word.setdefault(offer.word, []).append(offer)
    if word in by_word:
        return Match(word, tuple(by_word[word]), True)
    names = list(by_word)
    if not names:
        return None
    begun = [name for name in names if len(word) >= 2 and name.startswith(word)]
    close = difflib.get_close_matches(word, names, n=len(names), cutoff=CLOSE)
    found = list(dict.fromkeys([*begun, *close]))
    if not found:
        return None

    def rank(name: str) -> tuple[bool, bool, float, str]:
        return (name not in begun, any(offer.changes for offer in by_word[name]),
                -difflib.SequenceMatcher(None, word, name).ratio(), name)

    found.sort(key=rank)
    pick = tuple(by_word[found[0]])
    seen = {offer.offered for offer in pick}
    rest: list[Offer] = []
    for name in found[1:]:
        offer = by_word[name][0]
        if offer.offered in seen or len(rest) >= others:
            continue
        seen.add(offer.offered)
        rest.append(offer)
    return Match(found[0], pick, False, tuple(rest))
