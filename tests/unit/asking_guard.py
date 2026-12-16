# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The asking-last rule of the copy blocks, checked on every block the tests make dfr print.

A command that reads the terminal (``runnable.asks``: a question, a password, a pager, an editor, a
SQL session, or one that runs until Ctrl-C) is the last line of its block: pasted with lines after
it into a shell that reads a paste line by line (no bracketed paste: macOS's /bin/bash 3.2, bash
before 5.1), it reads them as its answer or its keys, and the commands after it never run, or run
out of order; with bracketed paste (zsh, bash 5.1 and later) they run whatever it was answered.
The host's renderer cuts its blocks so (``output.steps``), the admin shell's scripts are refused
when they would not (``setup_cmd._blk``); this module is the sweep over what the tests make it
print, so that a block built some other way is caught too:

- ``block_problems(lines)``: one block's lines as printed (plain or painted), grouped into the
  shell's statements (a line ending in `` \\`` goes on; ``if`` … ``fi``, ``for`` … ``done``,
  ``case`` … ``esac`` and ``{`` … ``}`` are one statement, which bash reads whole before it runs
  any of it: the bootstrap block's last ``if`` runs ``./dfr-run``); every statement but the last
  that holds a command that asks is a problem.
  A comment runs nothing: its words open no compound command, and a line of a comment alone is
  a statement of its own (pasted after a command that asks, it is that command's answer).
- ``text_problems(text)``: every block between copy markers in a printed text (the admin shell's
  scripts, dfr-fetch, dfr-run, install.sh, a child dfr, a screen written in-process), and the
  lines at indent 4 right under a label's note that are not (two one-line blocks under one label
  read as one).
- ``install()``: from the first test on, these report what they print, capture or read to
  ``seen``: ``output.copy_block`` (each module's name for it), ``Popen.communicate``
  (``subprocess.run``'s, ``check_output``'s), ``io.StringIO.getvalue`` (a screen written
  in-process, whatever built its blocks: ``copy_marker`` by hand, two blocks under one label),
  ``capsys``' and ``capfd``'s ``readouterr``, and what is read from a pseudo-terminal's leader
  (``pty.fork``, ``pty.openpty``, ``os.openpty``; read with ``os.read``, checked when it is closed
  or the test ends). ``problems()`` hands the conftests' autouse fixtures (tests/unit's and
  tests/fault's) what a test left there, and they fail it.

The tests that run tools 4 frozen from a34125c (``tests/unit/tools4``, whose dfr-fetch printed less
and its run line as one block) all stop before that block: the guard needs no exemption for them.
Tools 5 frozen from 1be2857 (``tests/unit/tools5``, before batch E's readable names) need none
either: their screens are this host's tools' (STYLE rule 45).
"""

from __future__ import annotations

import io
import os
import pty
import re
import subprocess
import sys
from collections.abc import Sequence
from typing import Any

from _pytest.capture import CaptureFixture

from dsql_fallback_replicator.cli import output
from dsql_fallback_replicator.runnable import Command, _words, asks

# The problems found since the test began (the conftest's fixture empties it).
seen: list[str] = []
_SGR = re.compile(r"\x1b\[[0-9;]*m")
# The words that open and close a compound command, which bash reads whole before it runs any of it.
_OPENS = frozenset(["if", "case", "do", "{"])
_CLOSES = frozenset(["fi", "esac", "done", "}"])


def _code(line: str) -> list[str]:
    """The words of ``line`` the shell runs: up to a comment (a word that starts with ``#``)."""
    words = _words(line)
    return next((words[:i] for i, word in enumerate(words) if word.startswith("#")), words)


def _depth(line: str) -> int:
    """How much deeper ``line`` leaves the compound commands: those it opens less those it closes
    (a comment's words neither)."""
    words = [word.rstrip(";") for word in _code(line)]
    return sum(word in _OPENS for word in words) - sum(word in _CLOSES for word in words)


def statements(lines: Sequence[str]) -> list[str]:
    """``lines`` (a block as printed, plain or painted) as the shell's statements, each one line:
    a line ending in `` \\`` joined with the next, a compound command (``if`` … ``fi``) whole,
    each without its comment; a line of a comment alone outside a compound command is one too (a
    command that asks before it reads it)."""
    logical: list[str] = []
    going = False
    for line in lines:
        text = _SGR.sub("", line).strip()
        if not text:
            continue
        part = text.removesuffix("\\").rstrip() if text.endswith(" \\") else text
        logical[-1:] = [f"{logical[-1]} {part}"] if going and logical else [*logical[-1:], part]
        going = text.endswith(" \\")
    found: list[str] = []
    depth = 0
    for line in logical:
        code = " ".join(_code(line))
        if depth > 0 and found:
            found[-1] = f"{found[-1]}; {code}" if code else found[-1]
        else:
            found.append(code or line)
        depth = max(0, depth + _depth(line))
    return found


def _statement_asks(statement: str) -> bool:
    try:
        return asks(Command(statement.replace("`", "'")))
    except ValueError:
        return False


def block_problems(lines: Sequence[str]) -> list[str]:
    """Each statement of the block ``lines`` but its last that holds a command that asks."""
    found = statements(lines)
    return [f"{statement!r} asks, but is not the last line of its block {found!r}"
            for statement in found[:-1] if _statement_asks(statement)]


# A label a block of commands goes under (output's): next:, then:, an item's →, the refusal's "Or,".
_LABEL = re.compile(r" *(?:next:|then:|→|Or,)(?= |$)")


def _command_line(line: str) -> bool:
    return line.startswith("    ") and len(line) > 4 and line[4] != " "


# A terminal's control sequences: color, a line cleared (``\\e[K``), the cursor moved.
_CSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


def _shown(line: str) -> str:
    """A line as a terminal leaves it: no control sequences, only what follows its last carriage
    return (a live line overwritten, a pseudo-terminal's CR LF)."""
    return _CSI.sub("", line).rstrip("\r").rsplit("\r", 1)[-1].rstrip()


def text_problems(text: str) -> list[str]:
    """``block_problems`` of every block in ``text``: those between copy markers, and the lines
    at indent 4 or more right under a label's note (``next: …:``) that are not (a notice's, or
    commands printed one block each where they read as one, as tools 4's dfr-fetch did)."""
    found: list[str] = []
    lines = [_shown(line) for line in text.split("\n")]
    number = 0
    while number < len(lines):
        line = lines[number]
        number += 1
        if line.lstrip().startswith(output.COPY_FROM) and output.is_copy_marker(line):
            block: list[str] = []
            while number < len(lines) and not output.is_copy_marker(lines[number]):
                block.append(lines[number])
                number += 1
            found += block_problems(block)
            continue
        if not _LABEL.match(line):
            continue
        more = 0                        # a note goes on over up to 3 more lines, to the one ending in ":"
        while not lines[number - 1].endswith(":") and more < 3 and number < len(lines) and lines[number].strip() \
                and not _command_line(lines[number]) and not _LABEL.match(lines[number]) \
                and not output.is_copy_marker(lines[number]):
            number, more = number + 1, more + 1
        if not lines[number - 1].endswith(":"):
            continue
        run: list[str] = []
        while number < len(lines) and lines[number].startswith("    ") and lines[number].strip() \
                and (run or _command_line(lines[number])) and not _LABEL.match(lines[number]):
            run.append(lines[number])
            number += 1
        if len(statements(run)) > 1:
            found += block_problems(run)
    return found


def _report(problems: Sequence[str]) -> None:
    seen.extend(problems)


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value if isinstance(value, str) else ""


_REAL_COPY_BLOCK = output.copy_block
_REAL_COMMUNICATE = subprocess.Popen.communicate
_REAL_READOUTERR = CaptureFixture.readouterr
_REAL_STRINGIO = io.StringIO
_REAL_READ, _REAL_CLOSE, _REAL_OPENPTY, _REAL_FORK = os.read, os.close, os.openpty, pty.fork
# What was read so far from each pseudo-terminal leader that is open.
_ptys: dict[int, bytearray] = {}


def _copy_block(lines: Sequence[str], *, color: bool = False, markers: bool = True) -> list[str]:
    _report(block_problems(list(lines)))
    return _REAL_COPY_BLOCK(lines, color=color, markers=markers)


def _communicate(self: Any, *args: Any, **kwargs: Any) -> Any:
    out, err = _REAL_COMMUNICATE(self, *args, **kwargs)
    _report(text_problems(_text(out)) + text_problems(_text(err)))
    return out, err


class _StringIO(_REAL_STRINGIO):
    """``io.StringIO`` whose ``getvalue`` reports the blocks of what was written: a screen a test
    renders in-process into one."""

    def getvalue(self) -> str:
        value = super().getvalue()
        _report(text_problems(value))
        return value


def _readouterr(self: Any) -> Any:
    captured = _REAL_READOUTERR(self)
    _report(text_problems(_text(captured.out)) + text_problems(_text(captured.err)))
    return captured


def _read(fd: int, size: int) -> bytes:
    data = _REAL_READ(fd, size)
    if fd in _ptys:
        _ptys[fd] += data
    return data


def _flush(fd: int) -> None:
    _report(text_problems(_text(bytes(_ptys.pop(fd, b"")))))


def _close(fd: int) -> None:
    if fd in _ptys:
        _flush(fd)
    _REAL_CLOSE(fd)


def _openpty() -> tuple[int, int]:
    leader, follower = _REAL_OPENPTY()
    _ptys[leader] = bytearray()
    return leader, follower


def _fork() -> tuple[int, int]:
    pid, fd = _REAL_FORK()
    if pid:
        _ptys[fd] = bytearray()
    return pid, fd


def problems() -> list[str]:
    """What the test left (each once): the leaders still open are read to here; ``seen`` is empty
    after it."""
    for fd in list(_ptys):
        _flush(fd)
    found, seen[:] = list(dict.fromkeys(seen)), []
    return found


def install() -> None:
    """The sweep's hooks, for the whole session: they only read what passes through them."""
    for module in list(sys.modules.values()):
        name = getattr(module, "__name__", "") or ""
        if name.startswith("dsql_fallback_replicator") and getattr(module, "copy_block", None) is _REAL_COPY_BLOCK:
            module.copy_block = _copy_block     # type: ignore[attr-defined]
    output.copy_block = _copy_block         # type: ignore[assignment]
    subprocess.Popen.communicate = _communicate     # type: ignore[method-assign]
    CaptureFixture.readouterr = _readouterr     # type: ignore[method-assign]
    io.StringIO = _StringIO                 # type: ignore[misc]
    os.read, os.close, os.openpty, pty.fork = _read, _close, _openpty, _fork   # type: ignore[assignment]
