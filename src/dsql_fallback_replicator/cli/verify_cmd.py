# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``verify`` and ``verify --pk`` (requirements 13-1~7; design §8; the 2026-12-18 redesign, G08).

They read DSQL directly, with the replicator's DSQL role, through the session of ``admin_tables``:
a mapping derived from a fresh DSQL catalog and the live target catalog. ``verify`` does not need
the lease.

``verify`` asks nothing (the user's decision 2 of 2026-12-18: it only compares and records each
table's result in ``_dfr_meta.verify_log``, which needs no undoing), in a terminal or without
one; ``--yes`` is still taken and changes nothing. While it compares, one live line on stderr
says which table, where it is among them and the run's time (``  ◌ comparing app.orders (2 of 3),
1m 5s of about 11m · safe to Ctrl-C``), erased before the result. The result is a short screen
(``_ending``): line 1 says the outcome (``done: 1 table differs from DSQL, only in rows
replication never wrote``), one ``✗`` row a table, and the one ``next:``; the full rendering
(each table's line, its columns, sample keys and origin, and the facts) is what ``--verbose``
prints and what the command's activity record keeps (``dfr logs --activity --grep verify -n 1
--output``). A table that could not be compared is a row and the others go on; Ctrl-C after a
table has ended says what was done and what is left (``stopped (Ctrl-C) at …``), before that main
says nothing was compared. It exits 0 when every table matches, 1 when a difference was found and
3 when a table could not be verified and none differed (D15); 130 when interrupted. ``--json``
writes ``verify_report``'s document, as before. ``verify --pk`` only reads, and asks nothing.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, TextIO

from .. import activity, eta
from ..apply.errors import classify
from ..config.model import ReplicatorConfig
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.model import TableMapping
from ..mapping.pk import display_pk
from ..redact import redact
from ..runnable import Command, dfr, dlq_list_command, quote, shown, tables_command
from ..services import Services
from ..supervisor import verify
from ..target import rows as target_rows
from ..target import server as target_server
from ..target.db import TargetDb, as_utc
from ..target.server import estimated_rows
from . import prompt
from .admin_tables import _table_list, open_session
from .live_line import SAFE, LiveLine, fitted, widest
from .live_line import terminal as live_terminal
from .output import (Check, WIDTH, after_ctrl_c, blocker_row, cells, count, format_duration, labelled_rows,
                     listed, look_row, marked_lines, next_block, padded, paint, prose_lines, say_details, state_line,
                     stop_rows, total)
from .prompt import GO, Gate
from .report import Fact, Report, cannot_tell, render_json

# D15: a table could not be verified, and none differed.
NOT_VERIFIED = 3
# How often the live line is drawn again (a test sets its own).
TICK_SECONDS = 1.0
# The rows a screen lists; the rest are counted (``✗ and 4 more tables``) and named in the log.
MAX_ROWS = 10
# A table name wider than this stands alone on its row (the one-word exemption).
NAME_COLUMN = 30

# A table that differs only in rows replication never wrote (canonical 4): the qualifier and the
# one next:, the same words on verify's, status's and the rollback dry run's screens.
NEVER_WROTE = "only in rows replication never wrote"
DECIDE = "decide which side is right; read how"
DECIDE_HELP = dfr("help", "verify_mismatch")
# Where a verify's record is (the details: line): named, so that a later command does not hide it.
RECORD = "verify"
# The next: of a table that is not replicated (verify --tables, verify --pk): imperative (conventions §3).
TABLES_LABEL = "see the replicated tables and how each maps to the target"


@dataclass(frozen=True)
class Options:
    """The options a printed ``dfr verify`` re-types."""

    chunk_rows: Optional[int] = None
    rps: Optional[float] = None
    as_of_replicated: bool = False
    extra: bool = True

    def command(self, tables: Optional[Sequence[str]] = None, *more: str, wait: Optional[bool] = None) -> Command:
        """``dfr verify`` with these options. Many tables go under repeated ``--tables`` (main's
        ``_JoinTables`` joins them), each list short enough for its line (``_groups``)."""
        return dfr(*self.words(tables, *more, wait=wait))

    def words(self, tables: Optional[Sequence[str]] = None, *more: str, wait: Optional[bool] = None) -> list[str]:
        words = ["verify"]
        for group in _groups(list(tables or ())):
            words += ["--tables", group]
        if self.chunk_rows:
            words += ["--chunk-rows", str(self.chunk_rows)]
        if self.rps:
            words += ["--max-dsql-qps", f"{self.rps:g}"]
        if self.as_of_replicated if wait is None else wait:
            words.append("--wait-for-replication")
        if not self.extra:
            words.append("--skip-extra-rows")
        return [*words, *more]


# The longest --tables list on a continuation line (``      --tables `` and `` \`` within 76
# cells); the first line's is ``_groups``'.
_LATER_TABLES = WIDTH - 2 - len("      --tables ")


def _groups(names: list[str]) -> list[str]:
    """``names`` comma-separated in as few lists as keep each on its line: the first after
    ``dfr verify --tables`` (its rehearsal form, ``runnable.shown``, counted), the others on a
    continuation line. Twenty names of 30 characters made one word of 600 columns."""
    if not names:
        return []
    first = WIDTH - 2 - cells(f"    {shown('dfr verify')} --tables ")
    groups = [names[0]]
    for name in names[1:]:
        room = first if len(groups) == 1 else _LATER_TABLES
        if cells(groups[-1]) + 1 + cells(name) > room:
            groups.append(name)
        else:
            groups[-1] += f",{name}"
    return groups


def command_block(command: Command) -> Optional[list[str]]:
    """A ``dfr verify`` command's lines for ``next_block(block=…)``, each without its indent 4,
    when it does not fit on one line: every ``--tables <list>`` and every option with its value
    stay on one line (``runnable.wrap_command`` would end a line at ``--tables``). None when it
    fits on one line (``next_block`` prints it as a command)."""
    words = [quote(word) for word in shlex.split(command.text)]
    head, units = " ".join(words[:2]), []
    rest = words[2:]
    while rest:
        word = rest.pop(0)
        if word.startswith("--") and rest and not rest[0].startswith("--"):
            word += " " + rest.pop(0)
        units.append(word)
    lines, line = [], shown(head)
    for position, unit in enumerate(units):
        last = position == len(units) - 1
        candidate = f"{line} {unit}"
        if cells("    " + candidate) + (0 if last else 2) <= WIDTH:
            line = candidate
            continue
        lines.append(line + " \\")
        line = "  " + unit
    lines.append(line)
    return lines if len(lines) > 1 else None


def next_lines(label: str, command: Command, *, color: bool = False) -> list[str]:
    """The one ``next:`` with a ``dfr verify`` command, laid out by ``command_block``."""
    block = command_block(command) if command.text.startswith("dfr verify") else None
    if block is None:
        return next_block(label, command, color=color)
    return next_block(label, where=command.where, block=block, color=color)


@dataclass
class Outcome:
    """One table: its report, or why it could not be compared."""

    key: str
    report: Optional[verify.TableReport]
    error: Optional[str] = None
    seconds: float = 0.0
    # The driver's words when ``error`` is the user's (``the connection to DSQL was lost``): the
    # record's line under the table's, and the JSON's error.
    detail: Optional[str] = None


@dataclass
class Result:
    """What one ``verify`` did, for the report."""

    keys: list[str]                                   # the tables asked for, in order
    outcomes: list[Outcome] = field(default_factory=list)
    interrupted: bool = False
    stopped_after: Optional[str] = None               # a connection stopped answering after this table's error
    current: Optional[str] = None                     # the table being compared when Ctrl-C came

    @property
    def rest(self) -> list[str]:
        """The tables not compared (interrupted, or the connection lost)."""
        done = {o.key for o in self.outcomes}
        return [k for k in self.keys if k not in done]

    @property
    def reports(self) -> list[verify.TableReport]:
        return [o.report for o in self.outcomes if o.report is not None]

    @property
    def exit_code(self) -> int:
        if self.interrupted:
            return int(ExitCode.INTERRUPTED)
        reports = self.reports
        if any(r.differences for r in reports):
            return int(ExitCode.RUNTIME_ERROR)
        if self.rest or any(o.report is None for o in self.outcomes) or not all(r.ok for r in reports):
            return NOT_VERIFIED
        return int(ExitCode.OK)


def _not_replicated(unknown: Sequence[str]) -> str:
    """Line 1 of ``verify --tables`` naming tables that are not replicated (G08-F3): the names on
    line 1 (the why stays off the default screen), as many as fit after ``error: ``, the rest
    counted; none when even one does not fit."""
    n = len(unknown)
    be = "is" if n == 1 else "are"
    forms = [f"{count(n, 'table')} {be} not replicated: {listed(list(unknown), k)}" for k in (3, 2, 1)]
    return next((form for form in forms if cells(form) <= WIDTH - len("error: ")),
                f"{count(n, 'table')} {be} not replicated")


def run_verify(cfg: ReplicatorConfig, services: Services, *, tables: Optional[str], chunk_rows: Optional[int],
               rps: Optional[float], as_of_replicated: bool, extra: bool, out: TextIO, as_json: bool = False,
               verbose: bool = False, progress: Optional[bool] = None,
               clock: Callable[[], float] = time.monotonic, gate: Gate = GO, err: Optional[TextIO] = None,
               screen: bool = True) -> int:
    """Compare ``tables`` (None: every replicated one) and record each table's result.

    It asks nothing, in a terminal or without one (G08; the 2026-12-18 decisions): ``gate`` gives
    only the color, whatever its mode. ``progress``: the live line on ``err`` (None: when ``err``
    is a terminal and not ``as_json``). ``clock``: seconds, for the durations and the live line.
    ``screen`` False (a caller's own screen, the rollback's): nothing on ``out`` but what the
    record keeps, and no stop screen of its own."""
    err = sys.stderr if err is None else err
    color = gate.color
    options = Options(chunk_rows, rps, as_of_replicated, extra)
    rows_per_chunk = chunk_rows or cfg.verify.chunk_rows
    session = open_session(cfg, services)
    try:
        keys = _table_list(session, tables)
        unknown = [k for k in keys if k not in session.mappings.tables or not session.mappings.tables[k].replicable
                   or k not in session.dsql_catalog.tables]
        if unknown:
            raise ReplicatorError(_not_replicated(unknown), why=", ".join(unknown), action=TABLES_LABEL,
                                  commands=(tables_command(every=True),))
        rate = rps or cfg.verify.source_rps
        each = _estimates(session.db, {k: session.mappings.tables[k] for k in keys})
        found = None if each is None else (sum(each.values()), _seconds(len(keys), sum(each.values()), rate=rate,
                                                                        chunk_rows=rows_per_chunk, extra=extra))
        last = [0.0]

        def pace() -> None:
            wait = last[0] + 1.0 / rate - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            last[0] = time.monotonic()

        terminal = (not as_json and live_terminal(err)) if progress is None else progress
        live = _Progress(err, keys, enabled=terminal, clock=clock, rate=rate, chunk_rows=rows_per_chunk,
                         extra=extra, rows=each, color=color)
        long = (terminal and not as_json and screen and long_verify_line(found) is not None
                and not (os.environ.get("TMUX") or os.environ.get("STY")))
        if long:
            # Printed once, before anything long has happened, and kept above the result (G08).
            err.write(look_row(long_verify_line(found) or "", color=color) + "\n")
            err.flush()
        wait = None
        if as_of_replicated:
            canary_wait = verify.wait_for_canary(lambda: services.open_target(cfg))

            def wait(ts_ns: int) -> bool:
                # A wait of up to a minute a chunk: the live line says so, so it does not look hung.
                live.waiting_for_replication(True)
                try:
                    return canary_wait(ts_ns)
                finally:
                    live.waiting_for_replication(False)
        result = Result(keys)
        stop: Optional[KeyboardInterrupt] = None
        started = clock()
        live.start()
        try:
            for key in keys:
                result.current = key
                began = clock()
                live.table(key)
                verifier = verify.TableVerifier(dsql=session.dsql, target=session.db,
                                                info=session.dsql_catalog.tables[key],
                                                mapping=session.mappings.tables[key], mappings=session.mappings,
                                                engine=cfg.target.engine, policy=session.policy, wait=wait,
                                                pace=pace, on_chunk=live.chunk)
                try:
                    report = verifier.run(rows_per_chunk, counts=True, reverse=extra)
                    verify.record(session.db, report)
                except Exception as exc:  # noqa: BLE001 - one table's error does not stop the others
                    dsql_ok, db_ok = _usable(session.dsql), _usable(session.db)
                    text, detail = error_text(exc), None
                    if classify(exc).connection and not (dsql_ok and db_ok):
                        # A lost connection in the user's words; the driver's in the record (F2).
                        side = "to DSQL" if not dsql_ok else "to the target"
                        text, detail = f"the connection {side} was lost", text
                    result.outcomes.append(Outcome(key, None, text, clock() - began, detail=detail))
                    if not dsql_ok or not db_ok:
                        result.stopped_after = key
                        break
                    continue
                result.outcomes.append(Outcome(key, report, None, clock() - began))
            result.current = None
        except KeyboardInterrupt as exc:
            result.interrupted, stop = True, exc
        finally:
            live.clear()
        took = clock() - started
        if stop is not None and not result.outcomes and not as_json:
            # Before the first table ended nothing was compared: main says so (its newline first),
            # with the command again.
            raise stop
        context = _origin_context(session.db, result.reports)
        report = verify_report(result, options, context, rate=rate, source="--max-dsql-qps" if rps else
                               "verify.source_rps", chunk_rows=rows_per_chunk, config=_config_label(cfg),
                               named=bool(tables))
        if as_json:
            document = render_json(report)
            document.update({"ok": result.exit_code == ExitCode.OK, "interrupted": result.interrupted,
                             "tables": [_table_json(o) for o in result.outcomes],
                             "not_compared": result.rest})
            out.write(json.dumps(document, indent=2, default=str) + "\n")
            if result.interrupted:
                # A program reads the JSON (rollback --verify): Ctrl-C stops it too, as before,
                # instead of handing it the tables done as if they were every table. A hangup
                # stays one (main exits 128 + its signal).
                raise stop if stop is not None else KeyboardInterrupt()
            return result.exit_code
        if stop is not None and not live.enabled:
            after_ctrl_c(err)
        facts = _facts(result, options, context, found=found, rate=rate,
                       source="--max-dsql-qps" if rps else "verify.source_rps", chunk_rows=rows_per_chunk)
        _show(out, result, options, context, facts=facts, took=took, verbose=verbose, color=color, screen=screen,
              stop=stop, apart=long)
        if stop is not None:
            if screen:
                prompt.tell_own_stop()          # the stop screen is printed: main adds nothing
            raise stop
        return result.exit_code
    finally:
        session.close()


# --------------------------------------------------------------------------- the estimate


# What a verification records (S38): rollback --verify's preview says it (cutback_cmd), in words
# that do not make a comparison sound like a write of the tables, nor name the state's schema (the
# 2026-12-07 output review, finding S14).
WOULD_RECORD = ("would change: only the record of each table's result on the target (status and the rollback "
                "trust a match); no table's rows")
# The same as the record's fact (G08): verify asks nothing, so it is a fact, not a preview.
RECORDED = "each table's result: status and the rollback trust a match"


def _row_count(rows: int) -> str:
    return f"{rows / 1_000_000:.1f} M" if rows >= 1_000_000 else f"{rows:,}"


def _seconds(tables: int, rows: int, *, rate: float, chunk_rows: int, extra: bool) -> float:
    """The seconds a comparison takes at ``rate``: two DSQL queries per chunk (its read time, then
    its rows), as many again to search for extra rows."""
    queries = 2 * (2 if extra else 1) * (tables + rows // max(chunk_rows, 1))
    return max(queries / rate, 1.0)


def estimate(db: TargetDb, tables: Sequence[TableMapping], *, rate: float, chunk_rows: int,
             extra: bool) -> Optional[tuple[int, float]]:
    """The target's row estimate of ``tables`` (``estimated_rows``) and the seconds a comparison
    takes at ``rate`` (``_seconds``); None without estimates."""
    try:
        rows = estimated_rows(db, [(m.target_schema, m.target_table) for m in tables])
    except Exception:  # noqa: BLE001 - an estimate is a help: the run goes on without it
        return None
    if rows is None:
        return None
    return rows, _seconds(len(tables), rows, rate=rate, chunk_rows=chunk_rows, extra=extra)


def _estimates(db: TargetDb, tables: dict[str, TableMapping]) -> Optional[dict[str, int]]:
    """Each table's row estimate from the target's statistics; None without them."""
    try:
        each = target_server.estimated_rows_each(db, [(m.target_schema, m.target_table) for m in tables.values()])
        db.rollback()
    except Exception:  # noqa: BLE001 - an estimate is a help: the run goes on without it
        return None
    if each is None:
        return None
    return {key: each.get((m.target_schema, m.target_table), 0) for key, m in tables.items()}


_UNREAD: Any = object()


def estimate_text(db: TargetDb, tables: Sequence[TableMapping], *, rate: float, chunk_rows: int, extra: bool,
                  when: str = "now", found: Optional[tuple[int, float]] = _UNREAD) -> str:
    """``45 tables with DSQL now: about 2.1 M rows, 12m at 30 DSQL queries per second``, from
    ``estimate`` (``found``: its answer, read already). Without estimates, the rate only. The
    rollback's own verify question says it (cutback_cmd)."""
    what = f"{count(len(tables), 'table')} with DSQL {when}"
    if found is _UNREAD:
        found = estimate(db, tables, rate=rate, chunk_rows=chunk_rows, extra=extra)
    if found is None:
        return f"{what}, at most {rate:g} DSQL queries per second"
    rows, seconds = found
    return (f"{what}: about {_row_count(rows)} {'row' if rows == 1 else 'rows'}, "
            f"{format_duration(seconds)} at {rate:g} DSQL queries per second")


# A verify estimated longer than this (other17 of the 2026-12-09 CLI benchmark, D40) outlasts what
# a Session Manager tab is trusted to stay open for (its idle timeout is 20 minutes by default):
# one ! row says so before the live line, in a terminal outside tmux and screen. How to install
# tmux is the runbook's ((a) Infrastructure, Long commands and idle sessions: dfr help a).
LONG_VERIFY_SECONDS = 15 * 60
LONG_VERIFY_NOTE = "closing this tab stops it, tmux does not; Ctrl-C is safe"


def _about(seconds: float) -> str:
    """An estimate past ``LONG_VERIFY_SECONDS`` to the nearest 5 minutes (``24m 2s``: ``25m``)."""
    return format_duration(max(LONG_VERIFY_SECONDS, round(seconds / 300) * 300))


def long_verify_line(found: Optional[tuple[int, float]]) -> Optional[str]:
    """``about 25m: closing this tab stops it, tmux does not; Ctrl-C is safe`` (the ! row's text)
    when ``estimate`` found more than ``LONG_VERIFY_SECONDS``; else None (no estimate: None)."""
    if found is None or found[1] <= LONG_VERIFY_SECONDS:
        return None
    return f"about {_about(found[1])}: {LONG_VERIFY_NOTE}"


def _shown_total(seconds: float) -> tuple[str, float]:
    """The live line's ``of about`` and the seconds it stays for: past ``LONG_VERIFY_SECONDS`` to
    the nearest 5 minutes (as the ! row says it), until the time passes that; else rounded up to
    whole minutes (it was to the nearest minute), until the time passes the estimate itself, as in
    the setup scripts' tick (the retest guide check of 2026-12-21, resumed clone)."""
    if seconds > LONG_VERIFY_SECONDS:
        text = _about(seconds)
        return text, float(max(LONG_VERIFY_SECONDS, round(seconds / 300) * 300))
    return format_duration(eta.rounded(seconds, 60)), seconds


class _Progress:
    """The live line of a run (G08): ``comparing <table>[ (<i> of <n>)], <elapsed>[ of about
    <total>][ · safe to Ctrl-C]``, the elapsed time and the estimate the whole run's; while a chunk
    waits for replication, ``comparing <table> (<i> of <n>), waiting for replication, <elapsed>``.
    Over 76 cells it drops `` · safe to Ctrl-C`` first, then ``of about``, then cuts the table's
    name: the place and the time are never cut. The total is ``_seconds`` of the target's
    statistics, each table's own count from DSQL once it is known; ``of about`` only for a run of
    a minute or more, and gone once the time passes it."""

    def __init__(self, err: TextIO, keys: Sequence[str], *, enabled: bool, clock: Callable[[], float], rate: float,
                 chunk_rows: int, extra: bool, rows: Optional[dict[str, int]], color: bool) -> None:
        self.keys = list(keys)
        self.rate, self.chunk_rows, self.extra = rate, chunk_rows, extra
        self.rows = dict(rows) if rows is not None else None
        self.key: Optional[str] = None
        self.waiting = False
        self.line = LiveLine(err, enabled=enabled, ticks=clock, every=TICK_SECONDS, color=color, form=self.forms)
        self.started = False

    @property
    def enabled(self) -> bool:
        return self.line.enabled

    def start(self) -> None:
        # The first table's name from the first frame (the line paints as it starts).
        self.key = self.keys[0] if self.keys else None
        self.line.__enter__()
        self.started = True

    def clear(self) -> None:
        if self.started:
            self.line.clear()

    def table(self, key: str) -> None:
        self.key, self.waiting = key, False
        self.line.say(key)

    def chunk(self, report: verify.TableReport) -> None:
        if self.rows is not None and self.key is not None and report.dsql_rows is not None:
            self.rows[self.key] = report.dsql_rows
        self.line.say(self.key or "")

    def waiting_for_replication(self, waiting: bool) -> None:
        self.waiting = waiting
        self.line.say(self.key or "")

    def total(self) -> Optional[float]:
        if self.rows is None:
            return None
        return _seconds(len(self.keys), sum(self.rows.values()), rate=self.rate, chunk_rows=self.chunk_rows,
                        extra=self.extra)

    def forms(self) -> list[str]:
        name = self.key or ""
        place = f" ({self.keys.index(name) + 1} of {len(self.keys)})" if len(self.keys) > 1 and name in self.keys \
            else ""
        elapsed = self.line.elapsed
        took = format_duration(elapsed)
        about = ""
        if self.waiting:
            def base(shown_name: str) -> str:
                return f"comparing {shown_name}{place}, waiting for replication, {took}"
        else:
            def base(shown_name: str) -> str:
                return f"comparing {shown_name}{place}, {took}"
            seconds = self.total()
            if seconds is not None and seconds >= 60:
                text, said = _shown_total(seconds)
                about = f" of about {text}" if elapsed <= said else ""
        whole = base(name)
        forms = [whole + about + SAFE, whole + about] if about else [whole + SAFE]
        forms.append(whole)
        # The name's room with the time at its widest, as LiveLine measures (the retest guide check
        # of 2026-12-21): the cut holds for the whole minute, and the place is never cut.
        room = WIDTH - cells("  ◌ ") - cells(base("")) - cells(widest(took)) + cells(took)
        forms.append(base(fitted(name, max(room, 1))))
        return forms


# --------------------------------------------------------------------------- a table's errors


def _usable(db: TargetDb) -> bool:
    """After a table's error: the connection still answers (rolled back first)."""
    try:
        return verify._answers(db)
    except Exception:  # noqa: BLE001 - a connection that cannot even roll back is not usable
        return False


def _config_label(cfg: ReplicatorConfig) -> str:
    """The configuration's file, for the JSON's ``config``, when this process loaded ``cfg`` from one."""
    from ..config import last_loaded

    loaded = last_loaded()
    return str(loaded.path) if loaded is not None and loaded.config is cfg else ""


def error_text(exc: BaseException) -> str:
    """One line for a table that could not be compared: what the driver says and its code."""
    if isinstance(exc, ReplicatorError):
        text = exc.what + (f": {exc.why}" if exc.why else "")
    else:
        diag = getattr(exc, "diag", None)
        primary = getattr(diag, "message_primary", None) if diag is not None else None
        text = (str(primary or getattr(exc, "msg", None) or exc).strip().splitlines() or [type(exc).__name__])[0]
        code = classify(exc).code if isinstance(exc, Exception) else ""
        if code.startswith(("pg:", "mysql:")):
            text += f" ({code})"
    return redact((text.splitlines() or [type(exc).__name__])[0])[:300]


def _table_json(outcome: Outcome) -> dict[str, Any]:
    if outcome.report is not None:
        return {**outcome.report.as_json(), "seconds": round(outcome.seconds, 1)}
    # Never ok and never complete: whoever reads the tables (rollback --verify) sees it was not verified.
    return {"table": outcome.key, "ok": False, "complete": False, "error": outcome.detail or outcome.error,
            "seconds": round(outcome.seconds, 1)}


# --------------------------------------------------------------------------- the table lines (the record)

# Holds a table line's duration together while it is wrapped; a space again when printed.
_GLUE = "\x00"


def _rows(r: verify.TableReport) -> int:
    return r.dsql_rows if r.dsql_rows is not None else r.rows_checked


def _extra(r: verify.TableReport) -> str:
    if r.extra_searched:
        return f"{r.extra:,} extra"
    if r.keys_checked:
        return f"{r.extra:,} extra before the search stopped"
    return "extra not checked"


def table_line(outcome: Outcome) -> str:
    """A table's line in the full rendering: ``match · 1,204 rows · 2s``."""
    r = outcome.report
    if r is None:
        return f"could not be verified: {outcome.error}"
    if r.whole_table_match:
        parts = ["match"]
    elif not r.differences:
        parts = ["no missing or different rows", _extra(r) if r.extra_searched or r.keys_checked
                 else "extra not checked"]
    else:
        parts = [f"{r.missing:,} missing", f"{r.different:,} different", _extra(r)]
    if r.changed:
        parts.append(f"{r.changed:,} changed during the check")
    if r.unverifiable:
        parts.append(f"{r.unverifiable:,} not decodable")
    parts += [count(_rows(r), "row"), format_duration(outcome.seconds)]
    return " · ".join(parts)


def _table_lines(outcome: Outcome, context: OriginContext, width: int) -> list[str]:
    """A table's line, then under it what the full rendering says of a table that differs or
    cannot be searched: where the differences are, the columns, sample keys, the rows
    replication wrote (G08-verify-verbose)."""
    text = table_line(outcome)
    if outcome.report is not None:
        # The duration (``5m 12s``) is one word: it moves to the next line whole, alone if need be
        # (``· 3s`` under the name would read as a list).
        head, sep, took = text.rpartition(" · ")
        text = head + sep + took.replace(" ", _GLUE)
    lines = [line.replace(_GLUE, " ") for line in
             prose_lines(text, indent=0, hang=width + 4, width=WIDTH, lead=f"  {padded(outcome.key, width)}  ",
                         orphans=False)]
    r = outcome.report
    if r is not None:
        for detail in _full_details(r, context):
            lines += prose_lines(detail, indent=4, hang=6, width=WIDTH)
    elif outcome.detail:
        # The driver's words, under the table's line in the user's (F2).
        lines += prose_lines(outcome.detail, indent=4, hang=4, width=WIDTH)
    return lines


def _written(r: verify.TableReport) -> str:
    """``rows replication wrote: 2, and 1 of them differs``: of the rows compared, those
    replication wrote since the first init, and how many of them differ."""
    wrote, differ = r.written_checked, r.written_differ
    if not wrote:
        return "rows replication wrote: none"
    if not differ:
        return f"rows replication wrote: {wrote:,}, and {'it matches' if wrote == 1 else 'they match'}"
    if wrote == 1:
        return "rows replication wrote: 1, and it differs"
    return f"rows replication wrote: {wrote:,}, and {differ:,} of them {'differs' if differ == 1 else 'differ'}"


def _full_details(r: verify.TableReport, context: OriginContext) -> list[str]:
    """The lines under a differing table's line (the full rendering)."""
    lines = []
    if not r.differences:
        if not r.ok and r.reverse_skipped:
            lines.append(f"target rows DSQL lacks cannot be searched for: {r.reverse_skipped}; no match is recorded")
        return lines
    origin = _origin_text(r, context)
    if origin:
        lines.append(origin)
    if r.columns:
        lines.append("differing columns: " + ", ".join(f"{c} ({n:,})" for c, n in sorted(r.columns.items())))
    if r.samples:
        lines.append(_samples(r))
    lines.append(_written(r))
    if r.not_compared:
        lines.append(f"not compared (parsed by the target or computed): {', '.join(r.not_compared)}")
    if r.changed:
        lines.append(f"{count(r.changed, 'row')} changed after the DSQL read: compared again by the next "
                     "verification")
    if r.unverifiable:
        lines.append(f"{count(r.unverifiable, 'DSQL row')} replication would not write (dead letters): not "
                     "compared")
    why = r.extra_not_searched
    if why:
        lines.append(f"extra-row search stopped after {count(r.keys_checked, 'key')}: {why}" if r.keys_checked
                     else f"extra rows not checked: {why}")
    return lines


def _origin_text(r: verify.TableReport, context: OriginContext) -> Optional[str]:
    """Where the differences are, in the full rendering, when line 1 does not say it already
    (``_kind`` never): in rows replication wrote, or in rows without a watermark while changes of
    the table are pending or watermarks may be gone (``_origin``'s conditions, in G08's words)."""
    kind = _kind(r, context)
    if kind == "never":
        return None
    never = r.differences - r.written_differ
    if r.written_differ:
        wrote = "1 difference in a row" if r.written_differ == 1 else f"{r.written_differ:,} differences in rows"
        if not never:
            return f"{wrote} replication wrote since the first init"
        rest = "1 in a row" if never == 1 else f"{never:,} in rows"
        return f"{wrote} replication wrote since the first init, {rest} without a replication watermark"
    on = "the difference is in a row" if r.differences == 1 else f"all {r.differences:,} differences are in rows"
    letters, held = context.pending.get(r.target, (0, 0))
    if letters or held:
        return (f"{on} without a replication watermark, and the table has {count(letters, 'pending dead letter')} "
                f"and {count(held, 'held record')}: changes the target has not got yet")
    return (f"{on} without a replication watermark: never written by replication, or written before the "
            "watermark horizon (watermarks are removed after the Kinesis retention plus 8 days), so this cannot "
            f"tell why {'it differs' if r.differences == 1 else 'they differ'}")


def _facts(result: Result, options: Options, context: OriginContext, *, found: Optional[tuple[int, float]],
           rate: float, source: str, chunk_rows: int) -> list[tuple[str, str]]:
    """The full rendering's facts: what is recorded, the estimate, the rate, the reads."""
    differing = any(r.differences for r in result.reports)
    recorded = RECORDED if options.extra else ("each table's differences; without the extra-row search no match "
                                               "is recorded")
    facts = [("recorded", recorded)]
    if found is not None:
        rows, seconds = found
        facts.append(("estimate", f"about {_row_count(rows)} {'row' if rows == 1 else 'rows'}, "
                                  f"{format_duration(seconds)} (the target's statistics)"))
    facts += [("rate", f"at most {rate:g} DSQL queries per second ({source})"),
              ("chunks", f"{count(chunk_rows, 'row')} per comparison")]
    if options.as_of_replicated:
        reads = "a chunk with differences waits for replication to pass its read (--wait-for-replication)"
        if any(r.lag_unknown for r in result.reports):
            reads += "; it did not pass every read time within the wait (no recent canary)"
    elif differing:
        reads = ("compared without waiting for replication: a row changed in DSQL within the replication lag "
                 "shows as a difference")
    else:
        reads = "compared without waiting for replication"
    facts.append(("reads", reads))
    facts.append(("watermarks", "complete: a key without one was never written by replication"
                  if context.watermarks_complete else "some may be removed already (older than the Kinesis "
                  "retention plus 8 days)"))
    return facts


# --------------------------------------------------------------------------- the screen (G08)

# The kinds of a table that differs, in the order line 1 and next: take them (G08): changes of it
# still pending, a difference in a row replication wrote, one replication may have written
# (watermarks may be gone), only rows replication never wrote.
KINDS = ("pending", "written", "may", "never")


def _kind(r: verify.TableReport, context: OriginContext) -> str:
    if r.written_differ:
        return "written"
    if context.pending.get(r.target, (0, 0)) != (0, 0):
        return "pending"
    if not context.watermarks_complete:
        return "may"
    return "never"


def _subject(n: int, m: int) -> str:
    """``1 table``, ``5 of 7 tables``: ``n`` of the ``m`` tables compared."""
    return count(n, "table") if m <= n else f"{n:,} of {count(m, 'table')}"


def _verb(n: int, one: str, many: str) -> str:
    return one if n == 1 else many


@dataclass
class _Ending:
    """A run's end as the screen says it: line 1's forms, its lead and paint, the rows, the next:."""

    lead: str
    forms: list[str]
    rows: list[tuple[str, str]] = field(default_factory=list)       # (mark, text) or ("row", line) as is
    label: Optional[str] = None
    command: Optional[Command] = None
    details: bool = False
    bold: bool = False              # done: painted bold, not green: a difference (exit 1)
    done_rows: list[str] = field(default_factory=list)              # a stop's done and to do rows


def _named_rows(items: list[tuple[str, str]], *, more: int = 0, width: Optional[int] = None
                ) -> list[tuple[str, str]]:
    """``✗ <table>  <text>`` rows, the names in one column (``width``, else the longest shown, at
    most ``NAME_COLUMN``; a longer name stands alone, its text under it at the text column), at
    most ``MAX_ROWS`` of them, then ``✗ and <n> more tables``."""
    shown_items = items[:MAX_ROWS]
    more += len(items) - len(shown_items)
    if width is None:
        width = min(max((cells(name) for name, _ in shown_items), default=0), NAME_COLUMN)
    rows: list[tuple[str, str]] = []
    for name, text in shown_items:
        head = f"  ✗ {padded(name, width)}  "
        if cells(name) > width:
            rows.append(("row", f"  ✗ {name}\n{' ' * (4 + width + 2)}{text}"))
        elif cells(head + text) <= WIDTH:
            rows.append(("row", head + text))
        else:
            rows.append(("row", "\n".join(prose_lines(text, indent=4 + width + 2, hang=4 + width + 2, width=WIDTH,
                                                      lead=head))))
    if more:
        rows.append(("✗", f"and {more:,} more {'table' if more == 1 else 'tables'}"))
    return rows


def _differs_text(r: verify.TableReport, room: int) -> str:
    """``572 of 573 rows differ in shipping_address``, then ``3 rows missing on the target``,
    ``1 row DSQL lacks``, ``extra rows not checked``, joined by ``, ``; over ``room`` cells without
    ``of <m>``, then with ``<k> columns``."""
    def text(of: bool, named: bool) -> str:
        parts = []
        if r.different:
            total_rows = _rows(r)
            columns = sorted(r.columns)
            where = (f" in {', '.join(columns)}" if named or len(columns) == 1 else f" in {len(columns)} columns") \
                if columns else ""
            if of and total_rows:
                parts.append(f"{r.different:,} of {count(total_rows, 'row')} "
                             f"{_verb(r.different, 'differs', 'differ')}{where}")
            else:
                parts.append(f"{count(r.different, 'row')} {_verb(r.different, 'differs', 'differ')}{where}")
        if r.missing:
            parts.append(f"{count(r.missing, 'row')} missing on the target")
        if r.extra:
            parts.append(f"{count(r.extra, 'row')} DSQL lacks")
        if not r.extra_searched:
            parts.append("extra rows not checked")
        return ", ".join(parts)

    for form in (text(True, True), text(False, True), text(False, False)):
        if cells(form) <= room:
            return form
    return text(False, False)


def _ending(result: Result, options: Options, context: OriginContext, *, took: float,
            stop: Optional[KeyboardInterrupt]) -> _Ending:
    """What the screen says at the end of a run (G08): line 1, the rows, the one next:."""
    m = len(result.keys)
    reports = result.reports
    failed = [o for o in result.outcomes if o.report is None]
    differing = [r for r in reports if r.differences]
    unsearched = [r for r in reports if not r.differences and not r.ok]
    end = total(took)
    if stop is not None:
        what = getattr(stop, "what", None)
        at = result.current or (result.rest[0] if result.rest else "")
        lead = f"stopped at {at}" if what else f"stopped (Ctrl-C) at {at}"
        matched = sum(1 for r in reports if r.whole_table_match)
        parts = [f"{matched:,} {_verb(matched, 'matches', 'match')} DSQL" if matched else "",
                 f"{len(differing):,} {_verb(len(differing), 'differs', 'differ')}" if differing else "",
                 f"{len(failed):,} could not be compared" if failed else ""]
        others = len(reports) - matched - len(differing)
        if others:
            parts.append(f"{others:,} without a recorded match")
        done = f"{len(result.outcomes):,} of {count(m, 'table')} compared"
        said = [p for p in parts if p]
        rest = result.rest
        left = None if not rest else rest[0] if len(rest) == 1 else (
            f"{rest[0]} and {len(rest) - 1:,} more {'table' if len(rest) == 2 else 'tables'}")
        label = "compare the table left" if len(rest) == 1 else f"compare the {count(len(rest), 'table')} left"
        return _Ending(lead, [what] if what else [""], label=label if rest else None,
                       command=options.command(rest) if rest else None, details=True,
                       done_rows=stop_rows(done + (": " + ", ".join(said) if said else ""), left))
    # One name column for every table the screen names (the failed ones, then the ones that
    # differ, then the ones that cannot be searched), and one row a table (conventions §2): the
    # text is cut to the room it has; the full sentence is the record's (``_table_lines``).
    names = [o.key for o in failed] + [r.table for r in differing] + [r.table for r in unsearched]
    width = min(max((cells(name) for name in names), default=0), NAME_COLUMN)
    room = WIDTH - 4 - width - 2
    kinds = {r.table: _kind(r, context) for r in differing}
    ordered = sorted(differing, key=lambda r: KINDS.index(kinds[r.table]))
    difference_rows = [(r.table, _differs_text(r, room)) for r in ordered]
    # Alone (cannot tell: line 1 says they cannot be searched for target rows DSQL lacks), a row
    # says why; next to other rows it says what it is.
    alone = not failed and not differing and not result.rest
    unsearched_rows = [(r.table, fitted((r.reverse_skipped or "") if alone else
                                        f"extra rows not checked: {r.reverse_skipped}", room)) for r in unsearched]
    if failed or (result.rest and result.stopped_after is not None):
        # Line 1 says what could not be compared, whatever else was found; next: compares it again.
        lost = [o.key for o in failed] + result.rest
        items = [(o.key, fitted(o.error or "", room)) for o in failed]
        rows = _named_rows(items, width=width)
        if result.rest:
            rows.append(("✗", f"{len(result.rest):,} more {_verb(len(result.rest), 'was', 'were')} not compared: the "
                              "connection stopped answering"))
        rows += _named_rows(difference_rows + unsearched_rows, width=width)
        reason = f"{_subject(len(lost), m)} could not be compared"
        return _Ending("cannot tell", [reason + end, reason], rows,
                       label=f"compare {'it' if len(lost) == 1 else 'them'} again", command=options.command(lost),
                       details=True)
    if differing:
        first = kinds[ordered[0].table]
        n = len(differing)
        lag_unknown = options.as_of_replicated and any(r.lag_unknown for r in reports)
        still = options.as_of_replicated and not lag_unknown and first in ("written", "may")
        if first == "pending":
            pending = sum(sum(context.pending.get(r.target, (0, 0))) for r in differing if kinds[r.table] == "pending")
            qualifier = (f"and {pending:,} of {'its' if n == 1 else 'their'} changes "
                         f"{_verb(pending, 'is', 'are')} not applied yet")
        elif first == "written":
            wrote = sum(r.written_differ for r in differing)
            qualifier = f"including {count(wrote, 'row')} replication wrote"
        elif first == "may":
            qualifier = "in rows replication may have written"
        else:
            qualifier = NEVER_WROTE
        verb = _verb(n, "differs", "differ")
        verb = f"still {verb}" if still else verb
        subject = _subject(n, m)
        forms = [f"{subject} {verb} from DSQL, {qualifier}{end}", f"{subject} {verb}, {qualifier}{end}",
                 f"{subject} {verb}, {qualifier}"]
        rows = _named_rows(difference_rows + unsearched_rows, width=width)
        again = [r.table for r in ordered if kinds[r.table] != "pending"]
        if first == "pending":
            letters = sum(context.pending.get(r.target, (0, 0))[0] for r in differing)
            label, command, details = "see the changes not applied yet", (dlq_list_command() if letters else
                                                                          dfr("status")), False
        elif lag_unknown:
            rows.append(("!", "it could not wait for replication (no recent canary)"))
            label = f"once replication is current, compare {'it' if len(again) == 1 else 'them'} again"
            command, details = options.command(again, wait=True), True
        elif first == "never":
            label, command, details = DECIDE, DECIDE_HELP, False
        elif options.as_of_replicated:
            label, command, details = "read what to do", DECIDE_HELP, True
        else:
            written = [r.table for r in ordered if kinds[r.table] in ("written", "may")]
            label = f"once DSQL has had no writes for 5 minutes, compare {'it' if len(written) == 1 else 'them'} again"
            command, details = options.command(written, wait=True), True
        return _Ending("done", forms, rows, label=label, command=command, details=details, bold=True)
    if unsearched:
        reason = f"{_subject(len(unsearched), m)} cannot be searched for target rows DSQL lacks"
        return _Ending("cannot tell", [reason + end, reason], _named_rows(unsearched_rows, width=width),
                       label="read what to do",
                       command=dfr("help", "verify_incomplete"), details=True)
    if all(r.whole_table_match for r in reports):
        reason = f"{count(m, 'table')} {_verb(m, 'matches', 'match')} DSQL"
        return _Ending("done", [reason + end, reason])
    reason = (f"{count(m, 'table')} {_verb(m, 'has', 'have')} no missing or different rows; no match is "
              "recorded")
    return _Ending("done", [reason + end, reason])


def _first_line(ending: _Ending, *, color: bool, record: bool) -> str:
    line = state_line(ending.lead, ending.forms, color=color and not ending.bold, record=record)
    if ending.bold and color:
        # A difference is an answer (exit 1), not all good: bold, not green (G08's paint).
        cut = len(ending.lead) + 1
        return paint(line[:cut], "bold", enabled=True) + line[cut:]
    return line


def _row_lines(ending: _Ending, *, color: bool) -> list[str]:
    lines = list(ending.done_rows)
    for kind, text in ending.rows:
        if kind == "row":
            parts = text.split("\n")
            lines += marked_lines(parts, color=color)       # a ! row yellow on every line
        elif kind == "✗":
            lines += blocker_row(text, color=color).split("\n")
        else:
            lines += look_row(text, color=color).split("\n")
    return lines


def _next_lines(ending: _Ending, *, color: bool) -> list[str]:
    if ending.command is None or ending.label is None:
        return []
    return next_lines(ending.label, ending.command, color=color)


def _show(out: TextIO, result: Result, options: Options, context: OriginContext, *, facts: list[tuple[str, str]],
          took: float, verbose: bool, color: bool, screen: bool, stop: Optional[KeyboardInterrupt],
          apart: bool) -> None:
    """The end of a run: the short screen on ``out`` and the full rendering in the record (with
    ``verbose``, the full rendering on both). After a failure, a stop or cannot tell, a dim
    ``details:`` line on the terminal only."""
    ending = _ending(result, options, context, took=took, stop=stop)
    first = _first_line(ending, color=False, record=screen)
    rows = _row_lines(ending, color=False)
    following = _next_lines(ending, color=False)
    width = min(max((cells(k) for k in result.keys), default=0), NAME_COLUMN)
    tables = [line for o in result.outcomes for line in _table_lines(o, context, width)]
    if not result.rest:
        rest: list[str] = []
    elif stop is not None:
        # G08-verify-interrupted's record: when it stopped, and what it had not compared yet.
        rest = ["", *prose_lines(f"{ending.lead} after {format_duration(took)}; not compared: "
                                 f"{', '.join(result.rest)}", indent=0, hang=2, width=WIDTH, orphans=False)]
    else:
        rest = prose_lines(f"not compared: {', '.join(result.rest)}", indent=2, hang=4, width=WIDTH)
    full_parts = [[first, *rows], tables + rest, labelled_rows(facts), following]
    full = "\n\n".join("\n".join(part) for part in full_parts if part)
    lead = "\n" if apart else ""
    if not screen:
        activity.show(out, "", full=lead + full + "\n")
        return
    if verbose:
        painted = [[_first_line(ending, color=color, record=False), *_row_lines(ending, color=color)], tables + rest,
                   labelled_rows(facts), _next_lines(ending, color=color)]
        activity.show(out, lead + "\n\n".join("\n".join(part) for part in painted if part) + "\n")
        return
    short = [[_first_line(ending, color=color, record=False), *_row_lines(ending, color=color)],
             _next_lines(ending, color=color)]
    activity.show(out, lead + "\n\n".join("\n".join(part) for part in short if part) + "\n", full=lead + full + "\n")
    if ending.details:
        say_details(out, RECORD, color=color, anchored=False)


# --------------------------------------------------------------------------- the report (--json)


def _verdict(result: Result) -> str:
    if result.interrupted:
        return f"interrupted: {len(result.outcomes)} of {count(len(result.keys), 'table')} done"
    reports = result.reports
    differ = sum(1 for r in reports if r.differences)
    failed = sum(1 for o in result.outcomes if o.report is None) + len(result.rest)
    unsearched = sum(1 for r in reports if not r.differences and not r.ok)
    parts = [f"{count(differ, 'table that differs', 'tables that differ')} from DSQL"] if differ else []
    for n, what in ((failed, "could not be verified"), (unsearched, "cannot be searched for extra rows")):
        if n:
            parts.append(f"{n} {what}" if parts else f"{count(n, 'table')} {what}")
    if differ:
        return "verify found " + ", ".join(parts)
    if parts:
        return cannot_tell("verify", ", ".join(parts))      # exit 3 (STYLE rule 5)
    if all(r.whole_table_match for r in reports):
        return f"verify passed: {count(len(reports), 'table matches', 'tables match')} DSQL"
    return (f"verify passed: no missing or different rows in {count(len(reports), 'table')}; extra "
            "rows not checked, so no match is recorded")


def _difference_text(r: verify.TableReport) -> str:
    """An item's first line in the JSON: the counts that are not 0 (re-test P-13); an extra-row
    search that did not end says so, 0 included."""
    columns = f" (columns: {', '.join(sorted(r.columns))})" if r.columns else ""
    counts = [f"{r.missing:,} missing" if r.missing else "", f"{r.different:,} different{columns}" if r.different
              else "", "" if r.extra_searched and not r.extra else _extra(r)]
    text = " · ".join(c for c in counts if c)
    if r.samples:
        text += " · sample keys: " + r.samples[0].split(" (", 1)[0] + (", …" if r.differences > 1 else "")
    return text


# A sample as verify records it: its key, then what differs (``TableReport.sample``).
_SAMPLE = re.compile(r"(.*) \((missing|extra|different: .*)\)", re.S)


def _samples(r: verify.TableReport) -> str:
    """``sample keys (10 of 88; different: status): 1, 10, …``: a kind all the samples share is
    said once (re-test P-18); mixed kinds, each after its key."""
    found = [_SAMPLE.fullmatch(s) for s in r.samples]
    kinds = {m.group(2) for m in found if m is not None}
    if len(kinds) == 1 and all(found):
        return (f"sample keys ({len(r.samples)} of {r.differences:,}; {kinds.pop()}): "
                + ", ".join(m.group(1) for m in found if m is not None))
    return f"sample keys ({len(r.samples)} of {r.differences:,}): " + ", ".join(r.samples)


def _never_wrote(r: verify.TableReport, context: OriginContext) -> bool:
    """The differences are all on rows the replicator never wrote, and that can be known: nothing
    of the table pending (a dead letter or a hold leaves no watermark) and no watermark removed
    yet (``_origin``'s conditions)."""
    return (not r.written_differ and context.watermarks_complete
            and context.pending.get(r.target, (0, 0)) == (0, 0))


def _details(r: verify.TableReport, context: OriginContext) -> list[str]:
    """The further lines of a table's item (the JSON's detail)."""
    lines = []
    if r.differences and not _never_wrote(r, context):
        lines.append(_origin(r, context))
    if r.columns:
        lines.append("differing columns: " + ", ".join(f"{c} ({n:,})" for c, n in sorted(r.columns.items())))
    if r.samples:
        lines.append(_samples(r))
    if r.not_compared:
        lines.append(f"not compared (parsed by the target or computed): {', '.join(r.not_compared)}")
    if r.changed:
        lines.append(f"{count(r.changed, 'row')} changed after the DSQL read: compared again by the next "
                     "verification")
    if r.unverifiable:
        lines.append(f"{count(r.unverifiable, 'DSQL row')} replication would not write (dead letters): not "
                     "compared")
    why = r.extra_not_searched
    if why and r.differences:
        lines.append(f"extra-row search stopped after {count(r.keys_checked, 'key')}: {why}" if r.keys_checked
                     else f"extra rows not checked: {why}")
    return lines


def _item(outcome: Outcome, context: OriginContext, options: Options) -> Check:
    """A table's item in the JSON document (``verify_report``); the screen has its own rows."""
    r = outcome.report
    if r is None:
        return Check("fail", outcome.key, f"could not be verified: {outcome.detail or outcome.error}",
                     "run it again for this table",
                     (options.command([outcome.key]),))
    if r.differences:
        never = "; none on a row the replicator wrote" if _never_wrote(r, context) else ""
        detail = "\n".join([_difference_text(r) + never, *_details(r, context)])
        resync = dfr("admin", "resync", "--tables", r.table)
        letters, held = (0, 0) if r.written_differ else context.pending.get(r.target, (0, 0))
        if letters or held:
            # Two remedies, each with its own commands (the 2026-12-07 output review, finding S13).
            return Check("fail", r.table, detail,
                         f"it has {count(letters, 'pending dead letter')} and {count(held, 'held record')}, changes "
                         "the target has not got yet: see them",
                         (dlq_list_command(), dfr("status", "--verbose")),
                         alternatives=(("or make the target equal to DSQL (the target's values are overwritten, "
                                        "NULLs included)", (resync,)),))
        return Check("fail", r.table, detail, "if DSQL is right, make the target equal to it (the target's values "
                     "are overwritten, NULLs included)", (resync,))
    if not r.ok:
        # The target's keys do not map back to DSQL keys: no pass can search it (D91).
        searched = f"; the search stopped after {count(r.keys_checked, 'key')}" if r.keys_checked else ""
        return Check("warn", r.table, f"no missing or different rows, but target rows DSQL lacks cannot be searched "
                     f"for{searched}: {r.reverse_skipped}; no match is recorded")
    if not r.whole_table_match:
        return Check("ok", r.table, "no missing or different rows; extra rows not checked (--skip-extra-rows), so no "
                     "match is recorded")
    return Check("ok", r.table, f"match · {count(_rows(r), 'row')}")


def verify_report(result: Result, options: Options, context: Optional[OriginContext] = None, *, rate: float,
                  source: str, chunk_rows: int, config: str = "", named: bool = False) -> Report:
    """The ``--json`` document's report: the verdict, an item per table with its commands, and the
    facts. The text screen is ``_ending``'s and the full rendering ``_show``'s."""
    context = context or OriginContext()
    reports = result.reports
    checks = [_item(o, context, options) for o in result.outcomes]
    differing = [r.table for r in reports if r.differences]
    if differing and not options.as_of_replicated:
        # Not "once replication has passed each read": a person's words (S23).
        checks.append(Check("info", "lag", "a row changed in DSQL within the replication lag shows as a difference",
                            f"to rule that out, compare {'it' if len(differing) == 1 else 'them'} again, each "
                            "read waiting for replication to catch up", (options.command(differing, wait=True),)))
    elif differing and any(r.lag_unknown for r in reports):
        checks.append(Check("warn", "replication", "it did not pass every read time within the wait (no recent "
                            "canary): recent changes can show as differences"))
    if result.stopped_after is not None and result.rest:
        checks.append(Check("fail", "not verified", f"{count(len(result.rest), 'table')} not compared: a "
                            f"connection stopped answering after the error on {result.stopped_after}",
                            "verify them once DSQL and the target answer", (options.command(result.rest),)))
    facts = [Fact("rate", f"at most {rate:g} DSQL queries per second ({source})"),
             Fact("chunks", f"{count(chunk_rows, 'row')} per comparison"),
             Fact("reads", "a chunk with differences waits for replication to pass its read (--wait-for-replication)"
                  if options.as_of_replicated else "compared without waiting for replication"),
             Fact("watermarks", "complete: a key without one was never written by the replicator"
                  if context.watermarks_complete else "some may be removed already (older than the Kinesis "
                  "retention plus 8 days)")]
    next_note, following = None, ()
    if result.interrupted and result.rest:
        next_note, following = "verify the rest", (options.command(result.rest),)
    more = options.command(result.keys if named else None, "--verbose")
    # The More line counts tables, not checks: "(1 table matched)" (S23).
    matched = all(r.whole_table_match for r in reports if not r.differences and r.ok)
    return Report(command="verify", config=config, checks=checks, facts=facts, verdict=_verdict(result),
                  next_note=next_note, next=following, exit_code=result.exit_code, more_command=more,
                  passed_words=("table matched", "tables matched") if matched else ("table passed", "tables passed"),
                  data={"tables": len(result.keys), "done": len(result.outcomes), "interrupted": result.interrupted})


@dataclass(frozen=True)
class OriginContext:
    """What tells a difference on a key without a watermark from one that predates the cut over."""

    # Watermark GC removes watermarks older than the Kinesis retention plus 8 days (9 at the
    # least): before that much time has passed since the first init, a key without one was
    # never written by the replicator.
    watermarks_complete: bool = True
    pending: dict[str, tuple[int, int]] = field(default_factory=dict)   # target table -> (dead letters, holds)


# The shortest watermark horizon: retention of at least 24 hours (min_retention_hours) plus the
# 7 days DSQL may still deliver and a day of margin (supervisor.gc.cutoff_ns).
WATERMARK_HORIZON = timedelta(days=9)


def _origin_context(db: TargetDb, reports: list[verify.TableReport]) -> OriginContext:
    """Read from the target; when it cannot be read (the connection is gone), nothing is claimed:
    every difference then reads as "cannot tell why"."""
    try:
        d = db.dialect
        row = db.fetchone(f"SELECT installed_at FROM {d.meta('meta_version')} WHERE id = 1")
        installed = as_utc(row[0]) if row and row[0] is not None else None
        pending: dict[str, tuple[int, int]] = {}
        for r in reports:
            if r.differences and not r.written_differ:
                letters = db.fetchone(f"SELECT count(*) FROM {d.meta('dlq')} WHERE status = 'pending' AND "
                                      "table_key = %s", (r.target,))
                held = db.fetchone(f"SELECT count(*) FROM {d.meta('hold')} WHERE table_key = %s", (r.target,))
                pending[r.target] = (int(letters[0]) if letters else 0, int(held[0]) if held else 0)
        db.rollback()
    except Exception:  # noqa: BLE001 - the tables' results are printed all the same
        return OriginContext(False, {})
    complete = installed is not None and datetime.now(timezone.utc) - installed < WATERMARK_HORIZON
    return OriginContext(complete, pending)


def _origin(r: verify.TableReport, context: OriginContext) -> str:
    """Whether the differences are on rows the replicator wrote, when the item's first line does not
    say that it never wrote them (``_never_wrote``): that is claimed only when it can be known, no
    change of the table still pending (a dead letter or a hold leaves no watermark) and watermark
    GC unable to have removed any yet. The JSON's words; the full rendering's are ``_origin_text``."""
    never = r.differences - r.written_differ
    if r.written_differ:
        wrote = "1 difference on a row" if r.written_differ == 1 else f"{r.written_differ:,} differences on rows"
        rest = "1 on a row" if never == 1 else f"{never:,} on rows"
        return f"{wrote} the replicator wrote since the first init, {rest} without a replication watermark"
    # No "(s)" (STYLE rule 3): "the difference is on a row", "all 3 differences are on rows".
    on = "the difference is on a row" if r.differences == 1 else f"all {r.differences:,} differences are on rows"
    letters, held = context.pending.get(r.target, (0, 0))
    if letters or held:
        return (f"{on} without a replication watermark, and the table has {count(letters, 'pending dead letter')} "
                f"and {count(held, 'held record')}: changes the target has not got yet")
    return (f"{on} without a replication watermark: never written by the replicator, or written before the "
            "watermark horizon (watermarks are removed after the Kinesis retention plus 8 days), so this cannot "
            f"tell why {'it differs' if r.differences == 1 else 'they differ'}")


# --------------------------------------------------------------------------- one row (--pk)


def _when(ts_ns: int, now: Optional[datetime] = None) -> str:
    """A watermark's time: ``03:08:12 UTC`` today, ``2026-12-17 03:08:12 UTC`` before."""
    moment = datetime.fromtimestamp(ts_ns / 1e9, timezone.utc)
    today = (now or datetime.now(timezone.utc)).date()
    return moment.strftime("%H:%M:%S UTC" if moment.date() == today else "%Y-%m-%d %H:%M:%S UTC")


def _row_ending(table: str, report: verify.RowReport, *, now: Optional[datetime] = None
                ) -> tuple[list[str], list[tuple[str, str]], Optional[tuple[str, Command]]]:
    """One row's line 1 forms, its rows and its next: (G08-verify-pk)."""
    name = table if report.table == table else f"{table} → {report.table}"
    key = f"key {display_pk(report.key)}"
    ok = report.in_dsql == report.in_target and not report.differing
    if ok and report.in_dsql:
        return [f"{name} {key} matches DSQL", f"{key} matches DSQL"], [], None
    if ok:
        return [f"{name} {key} is in neither DSQL nor the target", f"{key} is in neither DSQL nor the target"], [], None
    if report.watermark is None:
        clause = "replication never wrote this row"
    else:
        ts, deleted = report.watermark
        clause = f"replication {'deleted' if deleted else 'wrote'} it at {_when(ts, now)}"
    forms = [f"{name} {key} differs; {clause}", f"{key} differs; {clause}"]
    rows: list[tuple[str, str]] = []
    if report.in_dsql and not report.in_target:
        rows.append(("✗", "the target lacks this row"))
    elif report.in_target and not report.in_dsql:
        rows.append(("✗", "DSQL lacks this row"))
    elif len(report.differing) == 1:
        rows.append(("✗", f"column {report.differing[0]} differs"))
    else:
        rows.append(("✗", f"columns {', '.join(report.differing)} differ"))
    if report.held:
        rows.append(("!", "a later change of this row is held, not applied yet"))
    if report.dead_letters:
        rows.append(("!", f"{count(report.dead_letters, 'later change')} of this row "
                          f"{_verb(report.dead_letters, 'waits as a dead letter', 'wait as dead letters')}"))
    if report.dead_letters:
        step = ("see the changes not applied yet", dlq_list_command())
    elif report.held:
        step = ("see the changes not applied yet", dfr("status"))
    elif report.watermark is None:
        step = (DECIDE, DECIDE_HELP)
    else:
        step = ("read what to do", DECIDE_HELP)
    return forms, rows, step


def _row_table(table: str, report: verify.RowReport) -> list[str]:
    """The one row's table (the full rendering; ``--verbose``)."""
    ok = report.in_dsql == report.in_target and not report.differing
    lines = [f"  {table} → {report.table}  key {display_pk(report.key)}",
             f"  DSQL        {'present' if report.in_dsql else 'absent'}",
             f"  target      {'present' if report.in_target else 'absent'}"]
    if report.watermark:
        ts, deleted = report.watermark
        lines.append(f"  watermark   ts_ns {ts}{' (tombstone: deleted)' if deleted else ''}")
    else:
        lines.append("  watermark   none (never replicated)")
    lines.append(f"  hold        {'yes' if report.held else 'no'} · dead letters pending: {report.dead_letters}")
    if report.in_dsql and report.in_target:
        lines.append("  columns     " + ("all equal" if not report.differing
                                         else "differ: " + ", ".join(report.differing)))
    lines.append("  result      " + ("match" if ok else "differs"))
    return lines


def run_verify_row(cfg: ReplicatorConfig, services: Services, *, table: str, pk: list[str], show_values: bool,
                   out: TextIO, as_json: bool = False, verbose: bool = False, color: bool = False) -> int:
    """One row, read only (G08-verify-pk): line 1 is the answer (``done: app.orders key 1
    differs; replication never wrote this row``), a ``✗`` row says what differs, ``!`` rows what
    of the row is still pending, then the one next: (none for a match). ``verbose``: the row's
    table under the rows, which the record keeps too; ``show_values``: the table with each
    column's values, on the screen only (never in the log)."""
    session = open_session(cfg, services)
    try:
        mapping = session.mappings.tables.get(table)
        info = session.dsql_catalog.tables.get(table)
        if mapping is None or info is None or not mapping.replicable:
            raise ReplicatorError(f"{table} is not a replicated DSQL table", action=TABLES_LABEL,
                                  commands=(tables_command(every=True),))
        report = verify.check_row(dsql=session.dsql, target=session.db, info=info, mapping=mapping,
                                  mappings=session.mappings, engine=cfg.target.engine, policy=session.policy,
                                  key_texts=pk)
        ok = report.in_dsql == report.in_target and not report.differing
        columns = {c.name: c for c in mapping.columns}
        # Each value as the comparison sees it: a single-precision float by its shortest form.
        values = [(c, target_rows.shown(e, columns[c]), target_rows.shown(t, columns[c])) for c, e, t in report.values]
        if as_json:
            document: dict[str, Any] = {
                "schema_version": 1, "table": table, "target": report.table, "key": display_pk(report.key),
                "in_dsql": report.in_dsql, "in_target": report.in_target, "differing_columns": report.differing,
                "watermark": {"ts_ns": report.watermark[0], "deleted": report.watermark[1]} if report.watermark
                else None, "held": report.held, "dead_letters": report.dead_letters, "match": ok}
            if show_values:
                document["values"] = [{"column": c, "expected": e, "target": t} for c, e, t in values]
            out.write(json.dumps(document, indent=2) + "\n")
            return ExitCode.OK if ok else ExitCode.RUNTIME_ERROR
        forms, rows, step = _row_ending(table, report)

        def screen(*, paint_it: bool, record: bool, table_lines: Sequence[str]) -> str:
            first = state_line("done", forms, color=paint_it and ok, record=record)
            if paint_it and not ok:
                first = paint("done:", "bold", enabled=True) + first[len("done:"):]
            marks = [line for mark, text in rows
                     for line in (blocker_row if mark == "✗" else look_row)(text, color=paint_it).split("\n")]
            parts = [[first, *marks], list(table_lines)]
            if step is not None:
                parts.append(next_block(step[0], step[1], color=paint_it))
            return "\n\n".join("\n".join(part) for part in parts if part)

        table_lines = _row_table(table, report)
        full = screen(paint_it=False, record=True, table_lines=table_lines)
        if show_values:
            # The values on the screen only: the record keeps the table without them.
            shown_lines = [*table_lines[:-1], *(f"    {c:<24} DSQL→target {e}  target {t}" for c, e, t in values),
                           table_lines[-1]]
            activity.show(out, screen(paint_it=color, record=False, table_lines=shown_lines) + "\n",
                          full=full + "\n")
        elif verbose:
            activity.show(out, screen(paint_it=color, record=False, table_lines=table_lines) + "\n")
        else:
            activity.show(out, screen(paint_it=color, record=False, table_lines=()) + "\n", full=full + "\n")
        return ExitCode.OK if ok else ExitCode.RUNTIME_ERROR
    finally:
        session.close()


__all__ = ["DECIDE", "DECIDE_HELP", "LONG_VERIFY_SECONDS", "NOT_VERIFIED", "OriginContext", "Options", "Outcome",
           "Result", "WOULD_RECORD", "command_block", "error_text", "estimate", "estimate_text", "long_verify_line",
           "next_lines", "run_verify", "run_verify_row", "table_line", "verify_report"]
