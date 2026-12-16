# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The dfr commands a document shows, and whether each runs as shown (D108).

``commands(text)`` collects them from a Markdown text: every line of a code block that starts
with ``dfr `` (a line ending in `` \\`` goes on), and every ``dfr ...`` between backticks.
``problem(command)`` parses one as the wrapper passes it on and runs its handler up to the point
where it would read the configuration or act: ``stub_handlers()`` replaces that point, and every
function that would write under /etc, ask for a password, drive systemd or wait for a typed word,
with a sentinel (FE7, D35); ``dfr help TOPIC`` reads this checkout's docs. The runbook test uses them, and the guides' test in wave 3b.

**Between steps** (§8.8): the documents change in step 5, the code from step 1b on.
``DOCS_PENDING`` maps a text the documents still show to what the code prints or parses now:
``problem()`` checks a pending command as its replacement, and the guides' quoted-output test
looks for a pending fragment's replacement in ``src``. ``RENAMED_REASONS`` maps a status reason's
new code to the old one the runbook still names. A group whose change makes a documents' test fail
adds its entry; step 5 empties both.
"""

from __future__ import annotations

import re
import shlex
import sys
import types
from typing import Any, Optional

# The functions a documented command reaches instead of acting (§2.6).
STUBBED = (("commands", "load_config_from_args"), ("configure_cmd", "run_configure"), ("config_cmd", "run_config"),
           ("password_cmd", "run_password_set"), ("service_cmd", "run_service"), ("check_cmd", "run_check"),
           ("teardown_cmd", "run_teardown"), ("next_cmd", "run_next"), ("start_cmd", "run_start"),
           ("service_cmd", "run_stop"), ("check_cmd", "run_full_check"), ("configure_cmd", "run_rehearsal"))

# A text the documents still show -> what the code prints or parses now (S44, S45). Empty since
# step 5: the documents show what the code has.
DOCS_PENDING: dict[str, str] = {}
# A status reason's new code -> the old one the runbook still names (S45). Empty since step 5.
RENAMED_REASONS: dict[str, str] = {}


def pending(text: str) -> str:
    """``text`` with every ``DOCS_PENDING`` text in it replaced: what the code has now."""
    for shown, now in DOCS_PENDING.items():
        text = text.replace(shown, now)
    return text


class Reached(BaseException):
    """The handler got past its option checks to reading the configuration or acting."""


def _reached(*args: Any, **kwargs: Any) -> Any:
    raise Reached


# A --verbose title the docs quote, ``dfr 0.1.0 status: <path>`` or ``dfr 0.1.0 <command>: <path>``
# (V2-09 of the 2026-12-09 visual style v2): the tool's output, not a command.
TITLE = re.compile(r"dfr \d+\.\d+\.\d+(?: [a-z<> -]+)?:(?: |$)")
# The wrapper's own refusal the docs quote, ``dfr logs: --resync and --service: one of them``
# (deploy/dfr; the review of batch D, D-UX-10): a message, not a command (no word ends with :).
MESSAGE = re.compile(r"dfr [a-z-]+: ")


def commands(text: str) -> list[str]:
    """Every ``dfr`` command in a Markdown text: the code blocks' lines, then the backticked ones."""
    found: list[str] = []
    pending = ""
    in_block = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            in_block = not in_block
            continue
        if in_block:
            joined = pending + line.strip()
            if joined.endswith("\\"):
                pending = joined[:-1].rstrip() + " "
                continue
            pending = ""
            if joined.startswith("dfr ") and not TITLE.match(joined) and not MESSAGE.match(joined):
                found.append(joined)
    found += [command for command in re.findall(r"`(dfr [^`]+)`", text)
              if not TITLE.match(command) and not MESSAGE.match(command)]
    return found


def stub_handlers(monkeypatch: Any) -> None:
    """Every function of ``STUBBED`` raises ``Reached``; nothing asks (``DFR_NO_PROMPT=1``) and no
    instance metadata is read. A module another group writes in the same wave (check_cmd) is a fake
    one until it is there."""
    import importlib

    for module, function in STUBBED:
        name = f"dsql_fallback_replicator.cli.{module}"
        try:
            target = importlib.import_module(name)
        except ImportError:
            target = types.ModuleType(name)
            monkeypatch.setitem(sys.modules, name, target)
        monkeypatch.setattr(target, function, _reached, raising=False)
    monkeypatch.setenv("DFR_NO_PROMPT", "1")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    # dfr help TOPIC reads the installed guides and runbook: this checkout's here. main is imported
    # first: its DOCS (dfr --help's line) is topics.DOCS as imported, and a first import under the
    # patch would keep this checkout's path for the rest of the session.
    from pathlib import Path

    from dsql_fallback_replicator.cli import main as _main  # noqa: F401
    from dsql_fallback_replicator.cli import topics

    monkeypatch.setattr(topics, "DOCS", str(Path(__file__).resolve().parents[2] / "docs"))


def words_of(command: str) -> list[str]:
    """The words after ``dfr``, placeholders filled in, up to a redirection, a pipe (``dfr setup
    | less``, escaped ``\\|`` in a table cell) or a comment. A leading ``--config NAME`` (the
    wrapper's: a rehearsal's file, batch D) is the wrapper's, not the program's: left out."""
    from dsql_fallback_replicator.runnable import without_context

    # --to and --since take a time (STYLE rule 38), and refuse anything else before Kinesis is asked.
    text = re.sub(r"<[^>]*>", "x", re.sub(r"(--to |--since )'?<[^>]*>'?", r"\g<1>2026-12-03T04:59:00Z", command))
    words = []
    for word in shlex.split(text)[1:]:
        if word in (">", "|", "#") or word.startswith("#"):
            break
        words.append(word)
    return without_context(words)


def problem(command: str) -> Optional[str]:
    """Why a documented ``dfr`` command does not run as shown, or None. Must run with
    ``stub_handlers()`` in place. A command ``DOCS_PENDING`` names is checked as its replacement."""
    from dsql_fallback_replicator.cli.main import parse_args
    from dsql_fallback_replicator.errors import ConfigError

    # A usage's [options] is not a word anyone types; dfr help TOPIC's TOPIC is a title.
    words = [word for word in words_of(pending(command)) if not re.fullmatch(r"\[[^]]*\]", word)]
    if words == ["help", "TOPIC"]:
        words = ["help", "Contents"]
    try:
        args = parse_args(["c.yaml", *words])
    except SystemExit as exc:
        if exc.code == 0:     # --version, --help
            return None
        return "the CLI rejects it"
    if words[:1] == ["logs"]:
        return None           # the wrapper hands the journal's options to journalctl; parsed is all
    try:
        args.handler(args)
    except Reached:
        pass
    except ConfigError as err:
        return f"the CLI refuses its options: {err.what}"
    return None
