# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Structured JSON logs on stdout, redacted before they are written, and their view for a person.

Under systemd, stdout is the journal: each line then starts with its priority (``<3>`` for an
error), which journald takes off and records, so ``journalctl -p err`` (``dfr logs --errors``)
lists the errors only. Elsewhere (a pipe, a terminal, a test's buffer) the lines are plain JSON.

The journal keeps the JSON, which programs read; ``dfr logs`` shows a person each record as one
line (``render_journal``): ``01:49:39 UTC  ERROR  the replicator stopped after a fatal error ·
code=2``, the message first, then the fields as ``key=value``, without the logger and the second
time stamp, and a traceback indented under its line (the 2026-12-07 output review, finding S15). The
heartbeat (``alive``, once a minute: most of the journal) is one line, the verdict and the lag
first, then `` …`` after the last whole field that fits (G09 of the 2026-12-18 redesign). The
wrapper reads ``journalctl -o json`` as root and pipes it through ``dfr logs --render``, as dfr;
``dfr logs --output=cat`` (or ``-o json``) still gives journalctl's own lines, every field.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import textwrap
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timezone
from typing import Any, Optional, TextIO

from .redact import redact

LOGGER_NAME = "dsql_fallback_replicator"
# A background resync's transient unit (systemd.RESYNC_UNIT): its lines read ``resync · `` after
# the level (other31 of the 2026-12-09 CLI benchmark), so that a person tells them from run's.
RESYNC_UNIT = "dsql-fallback-replicator-resync"
RESYNC_LEAD = "resync · "


def to_journal(stream: TextIO, environ: Optional[Mapping[str, str]] = None) -> bool:
    """The stream is connected to the journal: systemd sets JOURNAL_STREAM to the ``device:inode``
    of the stream it gave the service, and a pipe or a file the service opened has another."""
    value = (os.environ if environ is None else environ).get("JOURNAL_STREAM", "")
    device, _, inode = value.partition(":")
    if not (device.isdigit() and inode.isdigit()):
        return False
    try:
        found = os.fstat(stream.fileno())
    except (AttributeError, OSError, ValueError):    # a buffer without a file (io.StringIO), or closed
        return False
    return (found.st_dev, found.st_ino) == (int(device), int(inode))


def journal_prefix(levelno: int) -> str:
    """The syslog priority journald reads at the start of a line: err, warning, info or debug."""
    if levelno >= logging.ERROR:
        return "<3>"
    if levelno >= logging.WARNING:
        return "<4>"
    if levelno >= logging.INFO:
        return "<6>"
    return "<7>"


class JsonFormatter(logging.Formatter):
    """One JSON object per line, its keys in the order level, msg, ts, logger, then the fields:
    the level and the message are what a reader of the journal looks for first."""

    def __init__(self, *, journal: bool = False) -> None:
        super().__init__()
        self.journal = journal

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "level": record.levelname,
            "msg": redact(record.getMessage()),
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "logger": record.name,
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            # Each string is masked before JSON escapes its quotes (a message quoting "password": "x"
            # would otherwise reach the final pass as \"password\": \"x\" and slip through).
            payload.update({k: redact(v) if isinstance(v, str) else v for k, v in fields.items()})
        if record.exc_info:
            payload["exc"] = redact(self.formatException(record.exc_info))
        text = redact(json.dumps(payload, default=str, ensure_ascii=False))
        return journal_prefix(record.levelno) + text if self.journal else text


def configure_logging(level: str, stream: TextIO = sys.stdout, *, journal: Optional[bool] = None) -> logging.Logger:
    """The program's logger, writing to ``stream``. ``journal`` None: the priority prefix is added
    when the stream is the journal (``to_journal``)."""
    logger = logging.getLogger(LOGGER_NAME)
    logger.handlers.clear()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter(journal=to_journal(stream) if journal is None else journal))
    logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger


def get_logger(name: str = "") -> logging.Logger:
    return logging.getLogger(f"{LOGGER_NAME}.{name}" if name else LOGGER_NAME)


def event(logger: logging.Logger, level: int, message: str, **fields: Any) -> None:
    """Log ``message`` with structured fields that appear as top-level JSON keys."""
    logger.log(level, message, extra={"fields": fields})


# --------------------------------------------------------------------------- the journal for a person (S15)

# The level as a person reads it, five letters at most so that the messages line up: Python's
# names, and journald's priorities (PRIORITY) for a line that is not one of run's records (systemd's
# own, a traceback on standard error).
_LEVELS = {"WARNING": "WARN", "CRITICAL": "CRIT"}
_PRIORITIES = {"0": "EMERG", "1": "ALERT", "2": "CRIT", "3": "ERROR", "4": "WARN", "5": "NOTE", "6": "INFO",
               "7": "DEBUG"}
# A record's keys that are not fields: shown as the line's level, message and time, or dropped.
_NOT_FIELDS = ("level", "msg", "ts", "logger", "exc")
# The view's width (S27): a record's message and fields wrap under the message.
VIEW_WIDTH = 76
# Holds a field's spaces while the line wraps (output.GLUE's way; a control character, so that it
# is never in the text: _shown makes every one an escape first).
_GLUE = "\x1f"
# The heartbeat run logs every minute (supervisor.jobs' _heartbeat): one line in the view, its
# fields in the order a person reads them (the verdict and the lag first; the JSON keeps its own),
# then MORE after the last whole field that fits (G09). ``dfr logs -o cat`` shows every field.
HEARTBEAT = "alive"
HEARTBEAT_ORDER = ("verdict", "canary_lag_seconds", "max_millis_behind", "dlq_pending", "hold", "incomplete_tx",
                   "received_1m", "applied_1m", "lww_skipped_1m", "record_balance", "workers", "owner")
MORE = " …"


def _shown(text: str) -> str:
    """Text from the journal for a terminal: control characters as escapes (a message could hold
    one that moves the cursor), a tab as a space."""
    return "".join(c if c.isprintable() else " " if c == "\t" else repr(c)[1:-1] for c in text)


# What a MESSAGE journalctl did not give shows: null is a field it did not read whole (4 KiB or
# more without --all, which the wrapper passes: a fatal error's traceback), which -o cat shows.
TOO_LONG = "(too long to show here: dfr logs -o cat shows it)"


def _message(value: Any) -> str:
    """journald's MESSAGE: a string; a list of byte values when it is not valid UTF-8; a list of
    strings when the entry has it more than once (each shown, one after the other); null when
    journalctl did not read it whole (``TOO_LONG``)."""
    if value is None:
        return TOO_LONG
    if isinstance(value, list):
        if value and all(isinstance(part, str) for part in value):
            return " ".join(value)
        try:
            return bytes(value).decode("utf-8", errors="replace")
        except (TypeError, ValueError):
            return TOO_LONG
    return str(value)


def _value(value: Any) -> str:
    """A field's value as ``key=value`` shows it: a word as it is, other text in double quotes,
    a number, a list or an object as JSON."""
    if isinstance(value, str):
        return value if value and not any(c.isspace() or c in '"=' for c in value) else json.dumps(value,
                                                                                                    ensure_ascii=False)
    return json.dumps(value, ensure_ascii=False, default=str, separators=(",", ":"))


def _moment(record: Optional[Mapping[str, Any]], entry: Mapping[str, Any]) -> Optional[datetime]:
    """When it was logged: the record's own time, else the journal's (microseconds since 1970)."""
    if record is not None and isinstance(record.get("ts"), str):
        try:
            found = datetime.fromisoformat(record["ts"])
            if found.tzinfo is not None:
                return found
        except ValueError:
            pass
    try:
        return datetime.fromtimestamp(int(entry["__REALTIME_TIMESTAMP"]) / 1e6, timezone.utc)
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None


def _stamp(moment: Optional[datetime], now: datetime) -> str:
    """``01:49:39 UTC`` on ``now``'s day, ``2026-12-06 23:59:58 UTC`` another day (STYLE rule 4,
    with the seconds a log needs)."""
    if moment is None:
        return "-"
    utc = moment.astimezone(timezone.utc)
    today = utc.date() == now.astimezone(timezone.utc).date()
    return f"{utc:%H:%M:%S} UTC" if today else f"{utc:%Y-%m-%d %H:%M:%S} UTC"


def journal_lines(entry: Mapping[str, Any], now: datetime, *, width: int = VIEW_WIDTH) -> list[str]:
    """One journal entry (``journalctl -o json``) as a person reads it: the time, the level and
    the message, then `` · `` and the fields as ``key=value``; a record's traceback under it.
    A line that is not one of run's records (systemd's own, an error block on standard error)
    keeps its text, a command line of it (indent 4) whole. A background resync's entry
    (``_SYSTEMD_UNIT`` its transient unit) has ``resync · `` after the level (other31); the lines
    under it hang under the message, after it."""
    text = _message(entry.get("MESSAGE"))
    record: Optional[dict[str, Any]] = None
    if text.startswith("{"):
        try:
            found = json.loads(text)
        except ValueError:
            found = None
        if isinstance(found, dict) and "msg" in found and "level" in found:
            record = found
    if record is not None:
        level = str(record.get("level") or "")
        level = _LEVELS.get(level, level)
    else:
        level = _PRIORITIES.get(str(entry.get("PRIORITY", "")), "INFO")
    lead = f"{_stamp(_moment(record, entry), now)}  {_shown(level):<5}  "
    if str(entry.get("_SYSTEMD_UNIT") or "").startswith(RESYNC_UNIT):
        lead += RESYNC_LEAD
    column = len(lead)
    if record is not None:
        message = _shown(str(record.get("msg") or ""))
        keys = [key for key in record if key not in _NOT_FIELDS]
        if message == HEARTBEAT and not record.get("exc"):
            ordered = [key for key in HEARTBEAT_ORDER if key in keys]
            ordered += [key for key in keys if key not in HEARTBEAT_ORDER]
            return [_heartbeat(lead + message, [_shown(f"{key}={_value(record[key])}") for key in ordered], width)]
        # A field is one word to the wrap, so that a quoted value with spaces is never cut, when it
        # fits the room after the lead; a longer one breaks at its spaces (a word longer than the
        # line, an ARN, stands alone on its line at the field column).
        fields = [field.replace(" ", _GLUE) if len(field) <= width - column else field
                  for field in (_shown(f"{key}={_value(record[key])}") for key in keys)]
        text = message + (" · " + " ".join(fields) if fields else "")
    else:
        text = _shown(text)
    if record is None and text.startswith("    "):
        lines = [lead + text]                   # a command of an error block: whole, to copy it
    else:
        lines = [line.replace(_GLUE, " ") for line in textwrap.wrap(
            text, width, initial_indent=lead, subsequent_indent=" " * column, break_long_words=False,
            break_on_hyphens=False)] or [lead.rstrip()]
    if record is not None and record.get("exc"):
        lines += [" " * column + _shown(line) for line in str(record["exc"]).splitlines()]
    return lines


def _cells(text: str) -> int:
    """A view line's columns, ``…`` as 2 (output.cells' ambiguous width)."""
    return len(text) + text.count("…")


def _heartbeat(head: str, fields: list[str], width: int) -> str:
    """The heartbeat's one line: ``head`` (the lead and the message), `` · `` and its fields while
    they fit ``width``, then ``MORE`` after the last whole one when some are left out."""
    line = head
    for number, field in enumerate(fields):
        joined = f"{line}{' · ' if number == 0 else ' '}{field}"
        if _cells(joined) + (0 if number == len(fields) - 1 else _cells(MORE)) > width:
            return line + MORE
        line = joined
    return line


def render_journal(lines: Iterable[str], out: TextIO, *,
                   now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> int:
    """``dfr logs``'s view: each ``journalctl -o json`` line read from ``lines`` written to ``out``
    as ``journal_lines`` shows it, flushed at once (``dfr logs -f`` follows through a pipe). A
    line that is not JSON is written as it is. Ctrl-C ends it (``-f`` is ended so), and a pager
    that quit stops it, without a word: 0."""
    try:
        for line in lines:
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except ValueError:
                entry = None
            shown = journal_lines(entry, now()) if isinstance(entry, dict) else [_shown(line.rstrip("\n"))]
            out.write("\n".join(shown) + "\n")
            out.flush()
    except KeyboardInterrupt:
        pass
    except BrokenPipeError:
        # The pager quit: nothing more to show, and nothing to say at exit either.
        try:
            os.dup2(os.open(os.devnull, os.O_WRONLY), out.fileno())
        except (AttributeError, OSError, ValueError):
            pass
    return 0
