# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin dlq [replay | purge]`` (requirements 8-4, 8-7, 19-17). ``admin dlq`` alone lists them and
only reads (S21; ``admin dlq list`` is its old name).

``replay`` applies each pending record again through the normal path, one record per batch
(``side_writer``): last-writer-wins skips it when a newer change of the key is already applied,
and that is reported. In the same transaction the dead letter is settled:

- applied, skipped as older, held on a UNIQUE conflict, or nothing to apply: ``replayed``;
- dead-lettered again: the new dead letter is folded into the old one (attempts + 1, the new
  error), so a record never has two pending rows.

``purge`` deletes rows. Their raw records may be the only copy left once Kinesis has trimmed
them (19-17). A purge of pending ones records, in the transaction of its DELETE, which DSQL tables
lost changes (``meta/dlq_purge``): after it, a rollback reads those tables as not verified until they
are verified again or reloaded (the CLI benchmark of 2026-12-09, rank 5). Its word is ``purge``, replayed-only
purges included.

Both change data and are used rarely (D14, D35): without ``--yes`` they preview what they would
do. In a terminal they then ask for ``yes`` (replay) or ``purge``; without one they say ``dry run: nothing changed``,
name the command with ``--yes`` (confirmed, S4) and exit 2, as ``replay --json`` without ``--yes``
does (the benchmark review of 2026-12-09, rank 10: it was 0). Every other command they print is a
person's: without ``--yes``, it shows and asks.
"""

from __future__ import annotations

import base64
import dataclasses
import json
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional, TextIO

from .. import activity
from ..apply.batch import BufferedRecord
from ..config.model import ReplicatorConfig
from ..errors import ConfigError
from ..exit_codes import ExitCode
from ..mapping.derive import derive_mappings
from ..mapping.pk import HASH_PREFIX, SEPARATOR, display_pk
from ..meta import dlq_purge, lease, schema
from ..runnable import dfr, dlq_list_command
from ..services import Services
from ..supervisor.catalog_refresh import known_tables
from ..target.catalog import load_catalog
from ..target.db import TargetDb, as_utc
from . import surface
from .output import (Check, apart, cells, command_lines, count, format_duration, listed, look_row, marked, printable,
                     prose_lines, section_lines, state_line, when, wrap)
from .prompt import DRY_RUN, Ask, confirm_question, confirmed_note, preview_then_ask
from .report import Report, render_json
from .side_writer import Totals, side_writer

STATUSES = ("pending", "replayed", "all")

AGAIN = "dead-lettered again"
# Each outcome's mark on the result's screen (the 2026-12-07 output review, CRIT-07); --json
# keeps the outcome's words.
_MARKS = {"applied": "✓", "skipped": "✓", "held": "!", AGAIN: "!"}


@dataclass(frozen=True)
class Letter:
    id: int
    shard_id: Optional[str]
    sequence_number: Optional[str]
    table_key: Optional[str]
    pk: Optional[str]
    ts_ns: Optional[int]
    raw: str
    error_class: str
    error_code: Optional[str]
    error_message: Optional[str]
    attempts: int
    received_at: datetime
    status: str
    replayed_at: Optional[datetime]

    def as_json(self, *, raw: bool = False) -> dict[str, Any]:
        out = {"id": self.id, "shard_id": self.shard_id, "sequence_number": self.sequence_number,
               "table": self.table_key, "pk": display_pk(self.pk) if self.pk else None, "ts_ns": self.ts_ns,
               "error_class": self.error_class, "error_code": self.error_code, "error": self.error_message,
               "attempts": self.attempts, "received_at": self.received_at.isoformat(), "status": self.status,
               "replayed_at": self.replayed_at.isoformat() if self.replayed_at else None}
        if raw:
            out["raw_json"] = self.raw
        return out


_COLUMNS = ("id, shard_id, sequence_number, table_key, pk, ts_ns, raw_json, error_class, error_code, error_message, "
            "attempts, received_at, status, replayed_at")


def _letter(r: Sequence[Any]) -> Letter:
    return Letter(int(r[0]), r[1], r[2], r[3], r[4], int(r[5]) if r[5] is not None else None, str(r[6]), str(r[7]),
                  r[8], r[9], int(r[10]), as_utc(r[11]), str(r[12]), as_utc(r[13]))  # type: ignore[arg-type]


def letters(db: TargetDb, *, status: str = "pending", table: Optional[str] = None, ids: Sequence[int] = (),
            limit: Optional[int] = None) -> list[Letter]:
    where: list[str] = []
    params: list[Any] = []       # status and table are text, ids are integers
    if status != "all":
        where.append("status = %s")
        params.append(status)
    if table:
        where.append("table_key = %s")
        params.append(table)
    if ids:
        where.append(f"id IN ({', '.join(['%s'] * len(ids))})")
        params += list(ids)
    sql = (f"SELECT {_COLUMNS} FROM {db.dialect.meta('dlq')}" + (" WHERE " + " AND ".join(where) if where else "")
           + " ORDER BY id" + (f" LIMIT {int(limit)}" if limit else ""))
    rows = db.fetchall(sql, params)
    db.rollback()
    return [_letter(r) for r in rows]


# --------------------------------------------------------------------------- list


@dataclass(frozen=True)
class Names:
    """DSQL names for the target tables dead letters record (``table_key`` is the target's): the
    name every other command and status use, and each table's key columns (``id=5``)."""
    dsql: dict[str, str] = field(default_factory=dict)          # target key -> DSQL schema.table
    key_columns: dict[str, tuple[str, ...]] = field(default_factory=dict)   # target key -> its key columns

    def table(self, target_key: Optional[str]) -> str:
        if not target_key:
            return "unknown table"
        return self.dsql.get(target_key, target_key)

    def key(self, target_key: Optional[str], pk: Optional[str]) -> str:
        if not pk:
            return ""
        columns = self.key_columns.get(target_key or "")
        values = pk.split(SEPARATOR)
        if not columns or len(columns) != len(values) or pk.startswith(HASH_PREFIX):
            return display_pk(pk)
        return ", ".join(f"{c}={display_pk(v)}" for c, v in zip(columns, values))

    def target_of(self, table: str) -> str:
        """``--table``: a DSQL name, or the target's."""
        return next((t for t, d in self.dsql.items() if d == table), table)


def table_names(cfg: ReplicatorConfig, db: TargetDb) -> Names:
    """From the catalogs init and the replicator keep in _dfr_meta, without DSQL: dead letters are
    listed while DSQL is down too. Empty when a catalog is missing; the target names are shown
    then."""
    dsql, target = load_catalog(db, "dsql"), load_catalog(db, "target")
    db.rollback()
    if dsql is None or target is None:
        return Names()
    mappings = derive_mappings(dsql, target, cfg.mapping, cfg.target.engine, known_source_tables=known_tables(dsql))
    found = [m for m in mappings.tables.values() if m.target_key]
    return Names({m.target_key: m.source_key for m in found}, {m.target_key: tuple(m.pk) for m in found})


def run_list(cfg: ReplicatorConfig, services: Services, *, status: str, table: Optional[str], limit: int,
             out: TextIO, as_json: bool = False, raw: bool = False, verbose: bool = False,
             color: bool = False) -> int:
    db = services.open_target(cfg)
    try:
        schema.require_current(db)
        frozen = lease.read_state(db).frozen_at is not None
        names = table_names(cfg, db)
        # One more than shown: "more" only when there is more, not whenever exactly --limit exist.
        found = letters(db, status=status, table=names.target_of(table) if table else None, limit=limit + 1)
        more = len(found) > limit
        found = found[:limit]
        counts = {s: int(n) for s, n in db.fetchall(f"SELECT status, count(*) FROM {db.dialect.meta('dlq')} "
                                                    "GROUP BY status")}
        db.rollback()
    finally:
        db.close()
    if as_json:
        out.write(json.dumps({"schema_version": 1, "counts": counts,
                              "letters": [{**x.as_json(raw=raw), "dsql_table": names.dsql.get(x.table_key or "")}
                                          for x in found]}, indent=2) + "\n")
        return ExitCode.OK
    now = datetime.now(timezone.utc)

    def screen(full: bool) -> str:
        return printable("\n".join(list_lines(found, counts, names, status=status, more=more, limit=limit,
                                              frozen=frozen, verbose=full, now=now, table=table)))

    shown = screen(verbose)
    # The record keeps the full rendering (each letter's error class, shard and sequence: the
    # 2026-12-18 redesign, decision 1); the screen shows what --verbose asked for.
    kept = shown if verbose else screen(True)
    activity.show(out, _painted(shown, color=color) + "\n", full=None if kept == shown else kept + "\n")
    return ExitCode.OK


def _painted(shown: str, *, color: bool) -> str:
    """A screen made printable (the data's control characters shown as escapes), then painted:
    painted first, ``printable`` would show the color's escapes as text. Its ``next:`` blocks and
    marks are found again in the printed lines (``output.section_lines``); a replay's ``·`` (no
    list bullet here) is a mark too (R-C of the 2026-12-08 output batch)."""
    if not color:
        return shown
    return "\n".join(marked(line, color=True) for line in section_lines(shown.split("\n"), color=True))


def _error_lines(message: str, *, width: int = 76, most: int = 3) -> list[str]:
    """A dead letter's error under it at indent 7, wrapped in cells (``output.wrap``, V2-16: a
    Hangul constraint or key column name is 2 cells a character): at most ``most`` lines, the last
    cut at a word and ended with `` …`` when the error goes on (textwrap's ``max_lines``)."""
    indent = " " * 7
    lines = wrap(message, width, initial_indent=indent, subsequent_indent=indent, orphans=False)
    if len(lines) <= most:
        return lines
    last = lines[most - 1]
    while cells(last + " …") > width and " " in last.strip():
        last = last.rstrip().rsplit(" ", 1)[0]
    return [*lines[:most - 1], last.rstrip() + " …"]


def list_lines(found: Sequence[Letter], counts: dict[str, int], names: Names, *, status: str, more: bool,
               limit: int, frozen: bool, verbose: bool, now: datetime, table: Optional[str] = None) -> list[str]:
    """One line per dead letter (table, key, age), then its error; the error class, shard and
    sequence with --verbose. Ends with the replay to run, with the ids shown (D108)."""
    order = {"pending": 0, "replayed": 1}
    summary = " · ".join(f"{n:,} {s}" for s, n in sorted(counts.items(), key=lambda c: order.get(c[0], 2))) or "none"
    lines = [f"dead letters: {summary}"]
    if not found:
        lines.append(f"  none {status}" if status != "all" else "  none")
    for x in found:
        key = names.key(x.table_key, x.pk)
        tried = f" · {x.attempts} attempts" if x.attempts > 1 else ""
        state = "" if x.status == "pending" else f" · {x.status}"
        lines += prose_lines(f"#{x.id}  {names.table(x.table_key)}{'  ' + key if key else ''}  · received "
                             f"{format_duration((now - x.received_at).total_seconds())} ago{tried}{state}",
                             indent=2, hang=7, width=76)
        lines += _error_lines(" ".join((x.error_message or x.error_class).split()))
        if verbose:
            lines += prose_lines(f"{x.error_class}/{x.error_code or '-'} · shard {x.shard_id or '-'} sequence "
                                 f"{x.sequence_number or '-'} · received {when(x.received_at, now)}",
                                 indent=7, hang=7, width=76)
    if more:
        more_text = dlq_list_command(status=status if status != "pending" else None, table=table, limit=limit * 2).text
        lines.append(f"  … more: {more_text}")
    pending = [x.id for x in found if x.status == "pending"]
    if pending and frozen:
        # A frozen target refuses replays: what was left at the freeze can only be reviewed (D95).
        lines.append("left at the freeze: a frozen target refuses replays")
        lines += command_lines("review them by hand; each record is in",
                               (dfr("admin", "dlq", "--json", "--raw"),), here="host", label="next:",
                               label_indent=0)
    elif pending:
        selection = (tuple(word for i in pending for word in ("--id", str(i))) if len(pending) <= 5 and not more
                     else ("--table", table) if table else ("--all",))
        lines += command_lines("fix the cause, then replay them", (dfr("admin", "dlq", "replay", *selection),),
                               here="host", label="next:", label_indent=0)
    return apart(lines)


# --------------------------------------------------------------------------- replay


def _data(raw: str) -> bytes:
    if raw.startswith("base64:"):
        return base64.b64decode(raw[len("base64:"):])
    return raw.encode("utf-8")


def _settle(letter: Letter, newest_id: int) -> Callable[[TargetDb], None]:
    """Runs in the replay batch's last transaction, after the applier wrote its dead letters."""
    def write(db: TargetDb) -> None:
        d = db.dialect
        table = d.meta("dlq")
        again = db.fetchone(f"SELECT id, error_class, error_code, error_message FROM {table} WHERE id > %s AND "
                            "raw_json = %s AND status = 'pending' ORDER BY id DESC LIMIT 1", (newest_id, letter.raw))
        if again is None:
            db.execute(f"UPDATE {table} SET status = 'replayed', replayed_at = {d.now} WHERE id = %s", (letter.id,))
            return
        db.execute(f"UPDATE {table} SET attempts = attempts + 1, error_class = %s, error_code = %s, "
                   f"error_message = %s, received_at = {d.now} WHERE id = %s",
                   (again[1], again[2], again[3], letter.id))
        db.execute(f"DELETE FROM {table} WHERE id > %s AND raw_json = %s AND status = 'pending'",
                   (newest_id, letter.raw))
    return write


def _selection(ids: Sequence[int], every: bool, table: Optional[str], *, other: str = "") -> tuple[str, ...]:
    """The options that chose the dead letters, as the operator gave them."""
    if ids:
        return tuple(word for i in ids for word in ("--id", str(i)))
    if table:
        return ("--table", table)
    return (other,) if other else ("--all",)


def _ids_text(ids: Sequence[int]) -> str:
    """``ids 3 to 14`` for a run without gaps, else the ids (the first 8)."""
    ids = sorted(ids)
    if len(ids) > 2 and ids[-1] - ids[0] == len(ids) - 1:
        return f"ids {ids[0]} to {ids[-1]}"
    return ("id " if len(ids) == 1 else "ids ") + listed([str(i) for i in ids], 8)


def _letters_lines(chosen: Sequence[Letter], names: Names, *, now: datetime, limit: int = 10) -> list[str]:
    """One line per dead letter of a preview: its id, DSQL table, key and age; the first ``limit``."""
    lines = []
    for x in chosen[:limit]:
        key = names.key(x.table_key, x.pk)
        lines.append(f"  #{x.id}  {names.table(x.table_key)}{'  ' + key if key else ''}  · received "
                     f"{format_duration((now - x.received_at).total_seconds())} ago")
    if len(chosen) > limit:
        lines.append(f"  … {len(chosen) - limit} more")
    return lines


def replay_preview(chosen: Sequence[Letter], names: Names, *, selection: Sequence[str],
                   now: datetime, missing: Sequence[int] = ()) -> tuple[Report, Ask]:
    """What ``dlq replay`` would apply again, and the word that confirms it (D14, D35).
    ``missing``: ids asked for that are not pending (the result says so too)."""
    many = len(chosen) != 1
    lines = _letters_lines(chosen, names, now=now)
    if missing:
        lines.append(f"  not pending (already replayed, or no such id): {listed([str(i) for i in missing], 8)}")
    report = Report(command="admin dlq replay", config="", checks=[],
                    verdict=f"dlq replay would apply {count(len(chosen), 'pending dead letter')} again "
                            f"({_ids_text([x.id for x in chosen])}); if a row changed again since, the newer "
                            "change is kept",
                    sections=[("", lines)],
                    data={"would_replay": [x.id for x in chosen]}, verbose_option=False, json_option=False)
    ask = Ask("yes", confirm_question("yes", f"replay {'them' if many else 'it'}"),
              (dfr("admin", "dlq", "replay", *selection, "--yes"),), again=(dfr("admin", "dlq", "replay", *selection),))
    return report, ask


def _previewed(path: str) -> int:
    """The exit of ``dlq <path>`` without a terminal and without --yes: 2, nothing changed (the
    benchmark review of 2026-12-09, rank 10; it was 0, S5)."""
    return surface.find(("admin", "dlq", path)).previewed_exit


def _previewed_json(report: Report, ask: Ask) -> dict[str, Any]:
    """--json without --yes: the preview as a document, exit 2; a script is never asked (D14)."""
    preview = dataclasses.replace(report, verdict=f"{DRY_RUN}; {report.verdict_line}", next_note=confirmed_note(ask),
                                  next=tuple(dataclasses.replace(command, confirmed=True) for command in ask.with_flag),
                                  exit_code=_previewed("replay"))
    return render_json(preview)


def _settled(outcome: str, path: str) -> Optional[int]:
    """The exit when the dead letters were not changed (None: go on): 0 declined, 2 previewed."""
    if outcome == "declined":
        activity.note("declined at the prompt")
        return ExitCode.OK
    return _previewed(path) if outcome == "previewed" else None


def run_replay(cfg: ReplicatorConfig, services: Services, *, ids: Sequence[int], replay_all: bool, out: TextIO,
               as_json: bool = False, table: Optional[str] = None, yes: bool = False,
               stdin: TextIO = sys.stdin, color: bool = False) -> int:
    """Apply pending dead letters again. Without --yes it previews them: in a terminal it asks
    for ``yes``, without one (or with --json) it says what it would do and the command with --yes
    (exit 2)."""
    if sum([bool(ids), replay_all, bool(table)]) != 1:
        raise ConfigError("give one of --id N (repeatable), --table SCHEMA.TABLE or --all")
    results: list[dict[str, Any]] = []
    tried: dict[int, int] = {}          # the attempts of each still failing, for the screen only
    totals = Totals()
    with side_writer(cfg, services) as writer:      # refuses a frozen target and triggers that would fire
        names = table_names(cfg, writer.db)
        chosen = letters(writer.db, status="pending", ids=ids, table=names.target_of(table) if table else None)
        missing = sorted(set(ids) - {x.id for x in chosen})
        if chosen and not yes:
            report, ask = replay_preview(chosen, names, selection=_selection(ids, replay_all, table),
                                         now=datetime.now(timezone.utc), missing=missing)
            if as_json:
                out.write(json.dumps(_previewed_json(report, ask), indent=2) + "\n")
                return _previewed("replay")
            stopped = _settled(preview_then_ask(report, ask, yes=False, out=out, stdin=stdin, color=color), "replay")
            if stopped is not None:
                return stopped
            # The ones shown and confirmed, still pending.
            chosen = letters(writer.db, status="pending", ids=[x.id for x in chosen])
        for letter in chosen:
            row = writer.db.fetchone(f"SELECT max(id) FROM {writer.db.dialect.meta('dlq')}")
            writer.db.rollback()
            newest = int(row[0]) if row and row[0] is not None else 0
            entry = BufferedRecord(letter.sequence_number or f"dlq:{letter.id}", letter.received_at, _data(letter.raw))
            batch = writer.batch(letter.shard_id or "dlq", [entry])
            batch = dataclasses.replace(batch, writes=(_settle(letter, newest),))
            before = Totals(**totals.as_json())
            writer.apply(batch, totals)
            results.append({"id": letter.id, "table": letter.table_key,
                            "dsql_table": names.dsql.get(letter.table_key or ""), "outcome": _outcome(before, totals)})
            tried[letter.id] = letter.attempts + 1
    if as_json:
        out.write(json.dumps({"schema_version": 1, "replayed": results, "not_pending": missing,
                              "totals": totals.as_json()}, indent=2) + "\n")
        return ExitCode.RUNTIME_ERROR if any(r["outcome"] == AGAIN for r in results) else ExitCode.OK
    lines = replay_lines(results, missing, tried=tried)
    activity.said(lines[0])
    out.write(_painted(printable("\n".join(lines)), color=color) + "\n")
    return ExitCode.RUNTIME_ERROR if any(r["outcome"] == AGAIN for r in results) else ExitCode.OK


def replay_lines(results: list[dict[str, Any]], missing: list[int], *,
                 tried: Optional[dict[int, int]] = None) -> list[str]:
    """The result first, as line 1 (``done:`` how many applied, how many still fail; ``nothing to
    do:`` none to replay: the 2026-12-18 redesign's leads), then each dead letter with its mark,
    then the one command to run next (C21, D108): the items and the ids not pending under line 1
    (the 2026-12-07 output review, CRIT-07). ``tried``: the attempts of each dead letter, counted
    with this one."""
    tried = tried or {}
    again = [r for r in results if r["outcome"] == AGAIN]
    kinds = {"applied": 0, "skipped": 0, "held": 0}
    for r in results:
        kind = r["outcome"].split(":")[0]
        if kind in kinds:
            kinds[kind] += 1
    other = len(results) - sum(kinds.values()) - len(again)
    if not results:
        lines = [state_line("nothing to do", "no dead letter to replay" if missing else "no pending dead letters",
                            record=False)]
    else:
        def parts(why: bool) -> str:
            return " · ".join([f"{kinds['applied']} applied"]
                              + ([f"{kinds['skipped']} skipped" + (" (a newer change is applied)" if why else "")]
                                 if kinds["skipped"] else [])
                              + ([f"{kinds['held']} held"] if kinds["held"] else [])
                              + ([f"{other} other"] if other else []) + [f"{len(again)} still failing"])
        # One line that never wraps (conventions §1): the skipped ones' reason goes first.
        lines = [state_line("done", [parts(True), parts(False)], record=False)]
    for r in results:
        outcome = r["outcome"]
        said = outcome if outcome != AGAIN else "still failing" + (
            f" (tried {tried[r['id']]} times)" if r["id"] in tried else "")
        mark = _MARKS.get(outcome.split(":")[0], "·")
        lines += prose_lines(f"#{r['id']}  {r.get('dsql_table') or r['table'] or 'unknown table'}  {said}",
                             indent=0, hang=4, width=76, lead=f"  {mark} ")
    if missing:
        lines += prose_lines(f"not pending (already replayed, or no such id): {', '.join(map(str, missing))}",
                             indent=0, hang=4, width=76, lead="  · ")
    if again:
        note = ("see the error of the one still failing" if len(again) == 1
                else f"see the errors of the {len(again)} still failing")
        lines += command_lines(note, (dlq_list_command(),), here="host", label="next:", label_indent=0)
    return apart(lines)


def _outcome(before: Totals, after: Totals) -> str:
    if after.dead_letters > before.dead_letters:
        return AGAIN
    if after.applied > before.applied:
        return "applied"
    if after.lww_skipped > before.lww_skipped:
        return "skipped: a newer change of this key is already applied"
    if after.held > before.held:
        return "held: waits on a UNIQUE conflict (dfr status --verbose shows holds)"
    if after.fragments > before.fragments:
        return "fragment stored; the replicator reassembles the record"
    return "nothing to apply (the table is not replicated, or a canary record)"


# --------------------------------------------------------------------------- purge


PURGE_WORD = "purge"


def _tables_text(tables: Sequence[str]) -> str:
    """``app.orders``, ``app.orders, app.items``, ``every table`` (a dead letter whose table does
    not map back: ``dlq_purge.EVERY``)."""
    if dlq_purge.EVERY in tables or not tables:
        return "every table"
    return listed(sorted(tables), 5)


def _one(tables: Sequence[str]) -> bool:
    """One table, or ``every table`` (singular, as English has it)."""
    return dlq_purge.EVERY in tables or len(tables) <= 1


def _until(tables: Sequence[str]) -> str:
    """What clears the purge (D17): a match as of a later DSQL time, or a reload finished after it."""
    return "it is verified again or reloaded" if _one(tables) else "they are verified again or reloaded"


def _read_as(tables: Sequence[str]) -> str:
    """The result's end: ``app.orders reads as not verified until it is verified again or
    reloaded``."""
    return f"{_tables_text(tables)} {'reads' if _one(tables) else 'read'} as not verified until {_until(tables)}"


def _purged_tables(letters: Sequence[tuple[Optional[str], Optional[int]]], names: Names) -> list[str]:
    """The DSQL tables of the pending dead letters, as the purge record keys them."""
    return sorted({names.dsql.get(key or "", dlq_purge.EVERY) if key else dlq_purge.EVERY for key, _ in letters})


def purge_preview(found: Sequence[tuple[int, str]], *, selection: Sequence[str],
                  frozen: bool, tables: Sequence[str] = ()) -> tuple[Report, Ask]:
    """What ``dlq purge`` would delete (``found``: the id and status of each), and the word that
    confirms it, ``purge`` (D14, D35; batch B's D18). Pending ones are a ``!``: changes the target
    never got, and once Kinesis has trimmed them the only copy (19-17); ``tables``: their DSQL
    tables (``dlq_purge.EVERY`` for one that does not map back), which a rollback reads after the
    purge as not verified until they are verified again or reloaded (D17)."""
    pending = sorted(i for i, status in found if status == "pending")
    done = len(found) - len(pending)
    many = len(found) != 1
    checks = []
    if pending:
        # What a rollback makes of it (D17): the purge record names the tables.
        # "after the purge", not "then": it read as "once older than the retention" (B-UX-16).
        detail = (f"{len(pending)} pending ({_ids_text(pending)}): changes the target never got; once older than "
                  f"the Kinesis retention, the only copy; after the purge, a rollback reads {_tables_text(tables)} "
                  f"as not verified until {_until(tables)}")
        if frozen:
            checks.append(Check("warn", "pending", detail, "a frozen target refuses replays: review them first",
                                commands=(dfr("admin", "dlq", "--json", "--raw"),)))
        else:
            # The ids, when they were typed or are few: --all would also replay pending dead letters
            # this purge does not delete.
            by_id = len(pending) <= 5 or tuple(selection[:1]) == ("--id",)
            replay = tuple(w for i in pending for w in ("--id", str(i))) if by_id else ("--all",)
            checks.append(Check("warn", "pending", detail, "replay them first",
                                commands=(dfr("admin", "dlq", "replay", *replay),)))
    which = "" if pending else "replayed "
    verdict = (f"dlq purge would delete {len(found)} {which}dead letter{'s' if many else ''} "
               f"({_ids_text([i for i, _ in found])})")
    if pending:
        verdict += f": {len(pending)} pending, {done} replayed"
    report = Report(command="admin dlq purge", config="", checks=checks, verdict=verdict,
                    data={"would_delete": sorted(i for i, _ in found)}, verbose_option=False, json_option=False)
    ask = Ask(PURGE_WORD, confirm_question(PURGE_WORD, f"delete {'them' if many else 'it'}"),
              (dfr("admin", "dlq", "purge", *selection, "--yes"),), again=(dfr("admin", "dlq", "purge", *selection),))
    return report, ask


def _names(cfg: ReplicatorConfig, db: TargetDb) -> Names:
    """The DSQL names the purge record keys pending letters by; none when the stored catalogs
    cannot be read or mapped: every letter then counts for every table (``dlq_purge.EVERY``),
    the safest reading. Read before the purge's own transaction (``table_names`` ends its read)."""
    try:
        return table_names(cfg, db)
    except Exception:  # noqa: BLE001 - "*" (every table) is what a purge without names records
        db.rollback()
        return Names()


def run_purge(cfg: ReplicatorConfig, services: Services, *, ids: Sequence[int], purge_all: bool, replayed: bool,
              yes: bool, out: TextIO, stdin: TextIO = sys.stdin, color: bool = False) -> int:
    """Delete dead letters. Without --yes it previews them: in a terminal it asks for ``purge``,
    without one it says what it would delete and the command with --yes (exit 2). ``color``: the
    CLI's decision for ``out``, for the preview's marks, labels and commands (R-A, R-C, R-D).

    The pending ones deleted are recorded (``dlq_purge.record``) in the DELETE's transaction:
    both commit, or neither. ``--replayed`` deletes and records no pending one."""
    if sum([bool(ids), purge_all, replayed]) != 1:
        raise ConfigError("give one of --id N (repeatable), --replayed or --all")
    db = services.open_target(cfg, admin=True)
    try:
        schema.require_current(db)
        table = db.dialect.meta("dlq")
        names = Names() if replayed else _names(cfg, db)
        if ids:
            where, params = f" WHERE id IN ({', '.join(['%s'] * len(ids))})", list(ids)
        elif replayed:
            where, params = " WHERE status = 'replayed'", []
        else:
            where, params = "", []
        if not yes:
            rows = db.fetchall(f"SELECT id, status, table_key FROM {table}{where} ORDER BY id", params)
            found = [(int(r[0]), str(r[1])) for r in rows]
            frozen = lease.read_state(db).frozen_at is not None
            db.rollback()
            if not found:
                out.write(state_line("nothing to do", "no dead letter matches", color=color) + "\n")
                return ExitCode.OK
            tables = _purged_tables([(r[2], None) for r in rows if str(r[1]) == "pending"], names)
            report, ask = purge_preview(found, frozen=frozen, tables=tables, selection=_selection(
                ids, purge_all, None, other="--replayed" if replayed else ""))
            stopped = _settled(preview_then_ask(report, ask, yes=False, out=out, stdin=stdin, color=color), "purge")
            if stopped is not None:
                return stopped
            # The ones shown and confirmed: a dead letter the replicator adds meanwhile is not
            # deleted.
            where, params = f" WHERE id IN ({', '.join(['%s'] * len(found))})", [i for i, _ in found]
        # The rows deleted are the rows counted and recorded: locked in the same transaction, so a
        # dead letter the replicator adds meanwhile is neither deleted nor miscounted.
        rows = db.fetchall(f"SELECT id, status, table_key, ts_ns FROM {table}{where} FOR UPDATE", params)
        letters = [(r[2], int(r[3]) if r[3] is not None else None) for r in rows if r[1] == "pending"]
        done = len(rows) - len(letters)
        for start in range(0, len(rows), 1000):
            chunk = [int(r[0]) for r in rows[start:start + 1000]]
            db.execute(f"DELETE FROM {table} WHERE id IN ({', '.join(['%s'] * len(chunk))})", chunk)
        # In the DELETE's transaction: a record that cannot be written deletes nothing.
        recorded = dlq_purge.record(db, letters, names.dsql, by=activity.who())
        db.commit()
    finally:
        db.close()
    # Line 1 the result; a purge of pending ones, what a rollback makes of it (D17) as its one row.
    lines = [state_line("done", f"{count(len(rows), 'dead letter')} deleted ({_purged(len(letters), done)})",
                        color=color)]
    if recorded:
        lines.append(look_row(_read_as(sorted(recorded)), color=color))
    out.write("\n".join(lines) + "\n")
    return ExitCode.OK


def _purged(pending: int, done: int) -> str:
    return f"{pending} pending, {done} replayed" if pending else f"{done} replayed, none pending"
