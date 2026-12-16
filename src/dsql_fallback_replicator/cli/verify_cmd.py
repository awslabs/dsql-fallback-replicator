# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``verify`` and ``verify --row`` (requirements 13-1~7; design §8).

They read DSQL directly, with the replicator's DSQL role, through the session of ``admin_tables``:
a mapping derived from a fresh DSQL catalog and the live target catalog. ``verify`` does not need
the lease.

``verify`` prints one line per table as it ends (in a terminal, the table being compared every
``PROGRESS_SECONDS`` too), then the report: the verdict and, by default, only the tables that
need a look, each with its command (D34). A table that could not be compared is one item and the
others go on; Ctrl-C reports the tables done and names the rest. It exits 0 when every table
matches, 1 when a difference was found and 3 when a table could not be verified and none
differed (D15); 130 when interrupted.

Each table's result is recorded, so ``verify`` first says what it compares and, in a terminal,
asks ``Type verify to compare them`` (``it`` for one table; S38, and the 2026-12-07 output review,
finding S14); declined, it exits 0; without a terminal and without ``--yes`` it shows that preview
and exits 2 (S5). ``verify --pk`` only reads and asks nothing.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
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
from ..runnable import Command, dfr, dlq_list_command, tables_command
from ..services import Services
from ..supervisor import verify
from ..target import rows as target_rows
from ..target.db import TargetDb, as_utc
from ..target.server import estimated_rows
from . import prompt
from .admin_tables import _table_list, open_session
from .output import Check, count, dumb_terminal, format_duration, prose_lines
from .report import Fact, Report, cannot_tell, render_json, render_text
from .prompt import GO, Gate

# D15: a table could not be verified, and none differed.
NOT_VERIFIED = 3
# How often a terminal shows the table being compared.
PROGRESS_SECONDS = 5.0


@dataclass(frozen=True)
class Options:
    """The options a printed ``dfr verify`` re-types."""

    chunk_rows: Optional[int] = None
    rps: Optional[float] = None
    as_of_replicated: bool = False
    extra: bool = True

    def command(self, tables: Optional[Sequence[str]] = None, *more: str, wait: Optional[bool] = None) -> Command:
        words = ["verify"]
        if tables:
            words += ["--tables", ",".join(tables)]
        if self.chunk_rows:
            words += ["--chunk-rows", str(self.chunk_rows)]
        if self.rps:
            words += ["--max-dsql-qps", f"{self.rps:g}"]
        if self.as_of_replicated if wait is None else wait:
            words.append("--wait-for-replication")
        if not self.extra:
            words.append("--skip-extra-rows")
        return dfr(*words, *more)


@dataclass
class Outcome:
    """One table: its report, or why it could not be compared."""

    key: str
    report: Optional[verify.TableReport]
    error: Optional[str] = None
    seconds: float = 0.0


@dataclass
class Result:
    """What one ``verify`` did, for the report."""

    keys: list[str]                                   # the tables asked for, in order
    outcomes: list[Outcome] = field(default_factory=list)
    interrupted: bool = False
    stopped_after: Optional[str] = None               # a connection stopped answering after this table's error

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


def run_verify(cfg: ReplicatorConfig, services: Services, *, tables: Optional[str], chunk_rows: Optional[int],
               rps: Optional[float], as_of_replicated: bool, extra: bool, out: TextIO, as_json: bool = False,
               verbose: bool = False, progress: Optional[bool] = None,
               clock: Callable[[], float] = time.monotonic, gate: Gate = GO) -> int:
    """``progress``: show the table being compared (None: when ``out`` is a terminal and not
    ``as_json``). ``clock``: seconds, for the durations and the progress. ``gate``: in a terminal
    it shows what it compares and asks ``Type verify to compare them`` (S38); without one and
    without ``--yes`` that preview, nothing compared or recorded, exit 2 (S5); ``GO`` (the
    default: ``--yes``, and the rollback's own calls, D36) asks nothing."""
    options = Options(chunk_rows, rps, as_of_replicated, extra)
    session = open_session(cfg, services)
    try:
        keys = _table_list(session, tables)
        unknown = [k for k in keys if k not in session.mappings.tables or not session.mappings.tables[k].replicable
                   or k not in session.dsql_catalog.tables]
        if unknown:
            raise ReplicatorError("these tables are not replicated", why=", ".join(unknown),
                                  action="these are the tables and how each maps to the target",
                                  commands=(tables_command(every=True),))
        rate = rps or cfg.verify.source_rps
        if gate.mode != "go":
            asked = _ask_first(session, keys, options, gate, rate=rate, chunk_rows=chunk_rows or cfg.verify.chunk_rows,
                               out=out, as_json=as_json, named=bool(tables))
            if asked is not None:
                return asked
        last = [0.0]

        def pace() -> None:
            wait = last[0] + 1.0 / rate - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            last[0] = time.monotonic()

        # The progress line rewrites itself (\r\033[K): not under TERM=dumb (V2-17).
        terminal = (not as_json and _isatty(out) and not dumb_terminal()) if progress is None else progress
        screen = _Screen(out, keys, enabled=not as_json, terminal=terminal, clock=clock)
        if gate.mode == "go":
            # After the question the preview above said what is compared, and at what rate (S14).
            screen.header(rate, "--max-dsql-qps" if rps else "verify.source_rps")
        wait = verify.wait_for_canary(lambda: services.open_target(cfg)) if as_of_replicated else None
        result = Result(keys)
        try:
            for key in keys:
                started = clock()
                screen.start(key)
                verifier = verify.TableVerifier(dsql=session.dsql, target=session.db,
                                                info=session.dsql_catalog.tables[key],
                                                mapping=session.mappings.tables[key], mappings=session.mappings,
                                                engine=cfg.target.engine, policy=session.policy, wait=wait,
                                                pace=pace, on_chunk=screen.chunk)
                try:
                    report = verifier.run(chunk_rows or cfg.verify.chunk_rows, counts=True, reverse=extra)
                    verify.record(session.db, report)
                except Exception as exc:  # noqa: BLE001 - one table's error does not stop the others
                    outcome = Outcome(key, None, error_text(exc), clock() - started)
                    result.outcomes.append(outcome)
                    screen.done(outcome)
                    if not _usable(session.dsql) or not _usable(session.db):
                        result.stopped_after = key
                        break
                    continue
                outcome = Outcome(key, report, None, clock() - started)
                result.outcomes.append(outcome)
                screen.done(outcome)
        except KeyboardInterrupt:
            result.interrupted = True
            screen.stop()
        context = _origin_context(session.db, result.reports)
        report = verify_report(result, options, context, rate=rate, source="--max-dsql-qps" if rps else
                               "verify.source_rps", chunk_rows=chunk_rows or cfg.verify.chunk_rows,
                               config=_config_label(cfg), named=bool(tables))
        if as_json:
            document = render_json(report)
            document.update({"ok": result.exit_code == ExitCode.OK, "interrupted": result.interrupted,
                             "tables": [_table_json(o) for o in result.outcomes],
                             "not_compared": result.rest})
            out.write(json.dumps(document, indent=2, default=str) + "\n")
            if result.interrupted:
                # A program reads the JSON (rollback --verify): Ctrl-C stops it too, as before,
                # instead of handing it the tables done as if they were every table.
                raise KeyboardInterrupt
        else:
            # No title: with --verbose it came after the tables' lines, above the verdict (re-test
            # P-18); the JSON keeps the configuration.
            out.write(render_text(report, verbose=verbose, title=False, color=gate.color) + "\n")
        return result.exit_code
    finally:
        session.close()


# What a verification records (S38): verify's and rollback --verify's preview say it, in words
# that do not make a comparison sound like a write of the tables, nor name the state's schema
# (the 2026-12-07 output review, finding S14). A heading that keeps its list on its line: a
# continuation hangs at 2 (V2-05).
WOULD_RECORD = ("would change: only the record of each table's result on the target (status and the rollback "
                "trust a match); no table's rows")
# verify's previewed exit (S5): it compared without a question before this change.
PREVIEWED_EXIT = int(ExitCode.CONFIG_ERROR)


def _row_count(rows: int) -> str:
    return f"{rows / 1_000_000:.1f} M" if rows >= 1_000_000 else f"{rows:,}"


def estimate(db: TargetDb, tables: Sequence[TableMapping], *, rate: float, chunk_rows: int,
             extra: bool) -> Optional[tuple[int, float]]:
    """The target's row estimate of ``tables`` (``estimated_rows``) and the seconds a comparison
    takes at ``rate``: two DSQL queries per chunk (its read time, then its rows), as many again to
    search for extra rows; None without estimates."""
    try:
        rows = estimated_rows(db, [(m.target_schema, m.target_table) for m in tables])
    except Exception:  # noqa: BLE001 - an estimate is a help: the question is asked without it
        return None
    if rows is None:
        return None
    queries = 2 * (2 if extra else 1) * (len(tables) + rows // max(chunk_rows, 1))
    return rows, max(queries / rate, 1.0)


_UNREAD: Any = object()


def estimate_text(db: TargetDb, tables: Sequence[TableMapping], *, rate: float, chunk_rows: int, extra: bool,
                  when: str = "now", found: Optional[tuple[int, float]] = _UNREAD) -> str:
    """``45 tables with DSQL now: about 2.1 M rows, 12m at 30 DSQL queries per second``, from
    ``estimate`` (``found``: its answer, read already). Without estimates, the rate only."""
    what = f"{_count(len(tables), 'table', 'tables')} with DSQL {when}"
    if found is _UNREAD:
        found = estimate(db, tables, rate=rate, chunk_rows=chunk_rows, extra=extra)
    if found is None:
        return f"{what}, at most {rate:g} DSQL queries per second"
    rows, seconds = found
    return (f"{what}: about {_row_count(rows)} {'row' if rows == 1 else 'rows'}, "
            f"{format_duration(seconds)} at {rate:g} DSQL queries per second")


# A verify estimated longer than this (other17 of the 2026-12-09 CLI benchmark, D40) outlasts what
# a Session Manager tab is trusted to stay open for (its idle timeout is 20 minutes by default):
# the preview says so in one ! line, and asks nothing more. ``--background`` is deferred.
LONG_VERIFY_SECONDS = 15 * 60
# The way to it, with its command (the review of batch D, D-UX-11): tmux, installed if it is not
# there, and the same verify inside it; the time to the nearest 5 minutes, as an estimate is.
LONG_VERIFY_NOTE = ("a closed Session Manager tab stops it; run it inside tmux, which this starts (runbook, "
                    "Infrastructure):")
TMUX = Command("sudo dnf install -y tmux && tmux")


def _about(seconds: float) -> str:
    """An estimate past ``LONG_VERIFY_SECONDS`` to the nearest 5 minutes (``24m 2s``: ``25m``)."""
    return format_duration(max(LONG_VERIFY_SECONDS, round(seconds / 300) * 300))


def long_verify_lines(found: Optional[tuple[int, float]], *, width: Optional[int]) -> list[str]:
    """``  ! about 40m for 4.1 M rows: a closed Session Manager tab stops it; run it inside tmux,
    which this starts (runbook, Infrastructure):`` and ``TMUX`` under it when ``estimate`` found
    more than ``LONG_VERIFY_SECONDS``; else nothing (no estimate: nothing either)."""
    if found is None or found[1] <= LONG_VERIFY_SECONDS:
        return []
    rows, seconds = found
    return [*prose_lines(f"about {_about(seconds)} for {_row_count(rows)} {'row' if rows == 1 else 'rows'}: "
                         f"{LONG_VERIFY_NOTE}", indent=2, hang=4, width=width, lead="  ! "), f"    {TMUX.text}"]


def _ask_first(session: Any, keys: Sequence[str], options: Options, gate: Gate, *, rate: float, chunk_rows: int,
               out: TextIO, as_json: bool, named: bool) -> Optional[int]:
    """What verify compares and records, then ``Type verify to compare them`` (S38). None to go on;
    else the exit code: 0 when the word was not typed, ``PREVIEWED_EXIT`` previewed (no terminal
    and no ``--yes``, or ``--json``, whose document asks nothing). A comparison estimated over
    ``LONG_VERIFY_SECONDS`` gets ``long_verify_lines`` after what it records (D40)."""
    tables = [session.mappings.tables[k] for k in keys]
    found = estimate(session.db, tables, rate=rate, chunk_rows=chunk_rows, extra=options.extra)
    what = estimate_text(session.db, tables, rate=rate, chunk_rows=chunk_rows, extra=options.extra, found=found)
    sections = [("", prose_lines(WOULD_RECORD, indent=0, hang=2, width=gate.width))]
    long = long_verify_lines(found, width=gate.width)
    if long:
        sections.append(("", long))
    report = Report(command="verify", config="", checks=[], verdict=f"verify: compare {what}",
                    sections=sections, verbose_option=False, json_option=False)
    ask = prompt.Ask("verify", f"Type verify to compare {'it' if len(keys) == 1 else 'them'}",
                     (options.command(list(keys) if named else None, "--yes"),))
    gate = replace(gate, out=out if gate.out is None else gate.out)
    if as_json or gate.mode == "preview":
        # A pipe on a terminal's output says so, and names the command that asks first (the text's).
        preview = prompt.previewed(report, ask, piped=not as_json and prompt.piped(gate.input, gate.output),
                                   exit_code=PREVIEWED_EXIT, data={"previewed": True})
        if as_json:
            gate.output.write(json.dumps(render_json(preview), indent=2, default=str) + "\n")
        else:
            gate.output.write(render_text(preview, more=False, width=gate.width, color=gate.color) + "\n")
        activity.note("previewed (no terminal)")
        return PREVIEWED_EXIT
    outcome = prompt.through(gate, report, ask)
    if outcome == "go":
        return None
    activity.note("declined at the prompt")
    return int(ExitCode.OK)


def _isatty(stream: object) -> bool:
    isatty = getattr(stream, "isatty", None)
    try:
        return bool(isatty and isatty())
    except ValueError:
        return False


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
    return {"table": outcome.key, "ok": False, "complete": False, "error": outcome.error,
            "seconds": round(outcome.seconds, 1)}


# --------------------------------------------------------------------------- the lines as tables end

# Holds a table line's duration together while it is wrapped; a space again when printed.
_GLUE = "\x00"


class _Screen:
    """The header, one line per table as it ends and, in a terminal, the table being compared."""

    def __init__(self, out: TextIO, keys: Sequence[str], *, enabled: bool, terminal: bool,
                 clock: Callable[[], float]) -> None:
        self.out = out
        self.keys = list(keys)
        self.enabled = enabled
        self.terminal = enabled and terminal
        self.clock = clock
        self.width = min(max((len(k) for k in keys), default=0), 30)
        self.key: Optional[str] = None
        self.started = 0.0
        self.shown_at: Optional[float] = None       # when the progress line was last written
        self.pending = False                        # a progress line waits for its end

    def header(self, rate: float, source: str) -> None:
        if self.enabled:
            n = len(self.keys)
            text = f"verify: {n} {'table' if n == 1 else 'tables'}, at most {rate:g} DSQL queries per second ({source})"
            self.out.write("\n".join(prose_lines(text, indent=0, hang=0, width=76)) + "\n")
            self.out.flush()

    def start(self, key: str) -> None:
        self.key, self.started, self.shown_at = key, self.clock(), None

    def chunk(self, report: verify.TableReport) -> None:
        if not self.terminal or self.key is None:
            return
        now = self.clock()
        if now - (self.shown_at if self.shown_at is not None else self.started) < PROGRESS_SECONDS:
            return
        self.shown_at = now
        self.out.write("\r\x1b[K" + self.line(report, now - self.started))
        self.out.flush()
        self.pending = True

    def line(self, report: verify.TableReport, elapsed: float) -> str:
        """``  app.orders  [3/45]  comparing… 1.2 M of about 4.0 M rows · 3m 10s · about 9m left``:
        the table's place among several, and this table's time left once it can tell (other6 of
        the 2026-12-09 CLI benchmark, D22: ``eta``). A line over 76 columns with the time left
        drops ``comparing…`` (``  app.orders  [3/45]  1.2 M of about 4.0 M rows · 3m 10s · about
        9m left``), then the time left, then is cut at 76."""
        # The noun agrees with the last number: "0 of about 1 row", "1 row", "2 rows" (X15).
        about = f" of about {_figure(report.dsql_rows)}" if report.dsql_rows else ""
        last = report.dsql_rows or report.rows_checked
        place = f"[{self.keys.index(self.key) + 1}/{len(self.keys)}]  " if len(self.keys) > 1 and self.key in self.keys \
            else ""
        left = (eta.seconds_left(report.rows_checked, elapsed, report.dsql_rows - report.rows_checked)
                if report.dsql_rows else None)
        head = f"  {self.key:<{self.width}}  {place}"
        rest = f"{_figure(report.rows_checked)}{about} {'row' if last == 1 else 'rows'} · {format_duration(elapsed)}"
        tail = f" · about {format_duration(eta.rounded(left))} left" if left is not None else ""
        for line in (f"{head}comparing… {rest}{tail}", *([f"{head}{rest}{tail}"] if tail else [])):
            if len(line) <= 76:
                return line
        return f"{head}comparing… {rest}"[:76]

    def done(self, outcome: Outcome) -> None:
        if not self.enabled:
            return
        lead = "\r\x1b[K" if self.pending else ""
        self.pending = False
        text = table_line(outcome)
        if outcome.report is not None:
            # The duration (``5m 12s``) is one word: it moves to the next line whole.
            head, sep, took = text.rpartition(" · ")
            text = head + sep + took.replace(" ", _GLUE)
        lines = prose_lines(text, indent=0, hang=self.width + 4, width=76, lead=f"  {outcome.key:<{self.width}}  ")
        self.out.write(lead + "\n".join(line.replace(_GLUE, " ") for line in lines) + "\n")
        self.out.flush()

    def stop(self) -> None:
        if self.pending:
            self.out.write("\n")
            self.pending = False


def _figure(n: int) -> str:
    """A row count on the live line: ``80,000``, ``1.2 M`` from a million (cutback's form)."""
    return f"{n / 1_000_000:.1f} M" if n >= 1_000_000 else f"{n:,}"


def _rows(r: verify.TableReport) -> int:
    return r.dsql_rows if r.dsql_rows is not None else r.rows_checked


def _extra(r: verify.TableReport) -> str:
    if r.extra_searched:
        return f"{r.extra:,} extra"
    if r.keys_checked:
        return f"{r.extra:,} extra before the search stopped"
    return "extra not checked"


def table_line(outcome: Outcome) -> str:
    """A table's line as it ends: ``match · 1,204 rows · 2s``."""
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


# --------------------------------------------------------------------------- the report


def _count(n: int, one: str, many: str) -> str:
    return count(n, one, many)


def _verdict(result: Result) -> str:
    if result.interrupted:
        return f"interrupted: {len(result.outcomes)} of {_count(len(result.keys), 'table', 'tables')} done"
    reports = result.reports
    differ = sum(1 for r in reports if r.differences)
    failed = sum(1 for o in result.outcomes if o.report is None) + len(result.rest)
    unsearched = sum(1 for r in reports if not r.differences and not r.ok)
    parts = [f"{_count(differ, 'table that differs', 'tables that differ')} from DSQL"] if differ else []
    for n, what in ((failed, "could not be verified"), (unsearched, "cannot be searched for extra rows")):
        if n:
            parts.append(f"{n} {what}" if parts else f"{_count(n, 'table', 'tables')} {what}")
    if differ:
        # Exit 1: an answer, not a failure; its ✗ items say where (re-test Q-68). Not "verify: …",
        # which read as the progress header above it (its review, UX-1); unpainted.
        return "verify found " + ", ".join(parts)
    if parts:
        return cannot_tell("verify", ", ".join(parts))      # exit 3 (STYLE rule 5)
    if all(r.whole_table_match for r in reports):
        return f"verify passed: {_count(len(reports), 'table matches', 'tables match')} DSQL"
    return (f"verify passed: no missing or different rows in {_count(len(reports), 'table', 'tables')}; extra "
            "rows not checked, so no match is recorded")


def _difference_text(r: verify.TableReport) -> str:
    """An item's first line: the counts that are not 0 (re-test P-13); an extra-row search that did
    not end says so, 0 included. The table's line keeps every count (``table_line``)."""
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
    yet (``_origin``'s conditions). The item's first line then says so (re-test P-13)."""
    return (not r.written_differ and context.watermarks_complete
            and context.pending.get(r.target, (0, 0)) == (0, 0))


def _details(r: verify.TableReport, context: OriginContext) -> list[str]:
    """The further lines of a table's item (--verbose)."""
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
    r = outcome.report
    if r is None:
        return Check("fail", outcome.key, f"could not be verified: {outcome.error}", "run it again for this table",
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
    """The report after the tables' lines: the verdict, the tables that need a look with their
    commands, and with --verbose the tables that match and the facts."""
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
        checks.append(Check("fail", "not verified", f"{_count(len(result.rest), 'table', 'tables')} not compared: a "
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
    GC unable to have removed any yet."""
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


def run_verify_row(cfg: ReplicatorConfig, services: Services, *, table: str, pk: list[str], show_values: bool,
                   out: TextIO, as_json: bool = False) -> int:
    session = open_session(cfg, services)
    try:
        mapping = session.mappings.tables.get(table)
        info = session.dsql_catalog.tables.get(table)
        if mapping is None or info is None or not mapping.replicable:
            raise ReplicatorError(f"{table} is not a replicated DSQL table",
                                  action="these are the tables and how each maps to the target",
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
        lines = [f"{table} → {report.table}  key {display_pk(report.key)}",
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
        if show_values:
            lines += [f"    {c:<24} DSQL→target {e}  target {t}" for c, e, t in values]
        lines.append("  result      " + ("match" if ok else "differs"))
        out.write("\n".join(lines) + "\n")
        return ExitCode.OK if ok else ExitCode.RUNTIME_ERROR
    finally:
        session.close()
