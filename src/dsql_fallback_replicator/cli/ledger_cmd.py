# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin transactions`` and ``admin transactions ack`` (requirements 19-3~5). ``admin
transactions`` alone lists them and only reads (S21; ``admin transactions show`` is its old name).

Reads and updates ``_dfr_meta.tx_ledger`` only. Safe while ``run`` is running: ``ack`` changes
only the status of incomplete transactions, and a late record still turns one ``complete``.

``ack`` is rare and hides what is missing (D14, D35): without ``--yes`` it previews the
transactions and the replays that would read their records again. In a terminal it then asks
for ``yes``; without one it says ``dry run: nothing changed`` and names the command with
``--yes`` (confirmed, S4; exit 2, the benchmark review of 2026-12-09, rank 10: it was 0). The ack
it suggests elsewhere is a person's: without ``--yes``.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Optional, TextIO

from .. import activity
from ..config import ReplicatorConfig
from ..errors import ConfigError
from ..exit_codes import ExitCode
from ..meta import ledger, schema
from ..runnable import Command, dfr, transactions_show_command
from ..services import Services
from . import surface
from .output import Check, apart, command_lines, count, look_row, prose_lines, state_line, when
from .prompt import Ask, confirm_question, preview_then_ask
from .report import Report


def run_ledger_show(cfg: ReplicatorConfig, services: Services, *, statuses: Sequence[str], limit: int,
                    as_json: bool, out: TextIO, now: Optional[datetime] = None, color: bool = False) -> int:
    db = services.open_target(cfg)
    try:
        schema.require_current(db)
        counts = ledger.counts(db)
        rows = ledger.show(db, statuses, limit)
        db.rollback()
    finally:
        db.close()
    if as_json:
        out.write(json.dumps({
            "version": 1,
            "counts": counts,
            "transactions": [{
                "tx_id": r.tx_id, "status": r.status, "total_records": r.total_records,
                "received_records": r.received_count, "missing_records": r.missing, "tables": list(r.table_keys),
                "first_arrival_at": r.first_arrival_at.isoformat(), "first_seen_at": r.first_seen_at.isoformat(),
                "last_seen_at": r.last_seen_at.isoformat(),
            } for r in rows],
        }, indent=2) + "\n")
        return ExitCode.OK
    now = now or datetime.now(timezone.utc)
    screen = "\n".join(show_lines(rows, counts, statuses=statuses, limit=limit, now=now, color=color)) + "\n"
    # The record keeps the full rendering (the 2026-12-18 redesign, decision 1): the other way out too.
    full = "\n".join(show_lines(rows, counts, statuses=statuses, limit=limit, now=now, verbose=True)) + "\n"
    activity.show(out, screen, full=full)
    return ExitCode.OK


# Records of one transaction arrive close together, not in order across shards: the replay of
# its missing records starts this long before the first one that arrived.
REPLAY_MARGIN = timedelta(minutes=1)


def replay_commands(incomplete: Sequence[ledger.LedgerRow]) -> tuple[Command, ...]:
    """The table replays that read the missing records of ``incomplete`` again, from a minute
    before the first of them arrived (C18, D108)."""
    since = (min(r.first_arrival_at for r in incomplete) - REPLAY_MARGIN).astimezone(timezone.utc)
    tables = sorted({t for r in incomplete for t in r.table_keys})
    return tuple(dfr("admin", "checkpoint", "replay", "--table", t, "--since", f"{since:%Y-%m-%dT%H:%M:%SZ}")
                 for t in tables)


def ack_command(tx_ids: Sequence[str], *, every: bool) -> Command:
    """``transactions ack`` of these (five at most, else ``--all``): a person's command, which
    shows them and asks (S4)."""
    chosen = ("--all",) if every or len(tx_ids) > 5 else tuple(w for tx in tx_ids for w in ("--tx", tx))
    return dfr("admin", "transactions", "ack", *chosen)


def _of(r: ledger.LedgerRow) -> str:
    """``2 of 3 records``, ``1 of 1 record``: the noun agrees with the total (X15)."""
    return f"{r.received_count:,} of {count(r.total_records, 'record')}"


def show_lines(rows: Sequence[ledger.LedgerRow], counts: dict[str, int], *, statuses: Sequence[str], limit: int,
               now: datetime, color: bool = False, verbose: bool = False) -> list[str]:
    """The counts, a line per transaction, and for incomplete ones the replays to run, with the
    tables and the time already in the ledger (C18, D108): one next:, the first table's replay (the
    conventions' one command; the transaction's row names every table). A blank line before
    ``next:``; ``color``: the labels and commands painted (the review of 2026-12-08). ``verbose``
    (the record's full rendering): a replay per table (each asks, so each a block of its own), and
    the other way out, the acknowledgement, as a second next: that says "or" (CRIT-08)."""
    # Lowercase as every other command's first line; the times as every screen's (CRIT-08).
    lines = ["transactions: " + " · ".join(f"{counts[status]:,} {status}" for status in ledger.STATUSES)]
    if not rows:
        lines.append(f"  none {' or '.join(statuses)}")
        return lines
    width = max(len(r.tx_id) for r in rows)
    for r in rows:
        lines += prose_lines(f"{r.status:<12} {_of(r)} · first arrived "
                             f"{when(r.first_arrival_at, now)}", indent=0, hang=width + 4, width=76,
                             lead=f"  {r.tx_id:<{width}}  ")
        lines += prose_lines(f"tables: {', '.join(r.table_keys) or '-'}", indent=width + 4, hang=width + 12,
                             width=76)
    if len(rows) == limit:
        lines.append(f"  … more: {transactions_show_command().text} --limit {limit * 2}")
    incomplete = [r for r in rows if r.status == "incomplete"]
    if incomplete:
        # One line (conventions §3): a record already applied losing to a newer change is the
        # runbook's to say, not the label's.
        replays = replay_commands(incomplete)
        lines += command_lines("read the records that did not arrive again", replays if verbose else replays[:1],
                               here="host", label="next:", label_indent=0, color=color)
        if verbose:
            every = len(incomplete) < counts.get("incomplete", 0)
            # The other way out is a second next: that says "or" (CRIT-08: no "Or," label anywhere
            # else; then: is for the step that follows, R8), not a step after the replay.
            lines += command_lines("or, once the cause is known, acknowledge them instead",
                                   (ack_command([r.tx_id for r in incomplete], every=every),), here="host",
                                   label="next:", label_indent=0, color=color)
    return apart(lines)


def ack_preview(incomplete: Sequence[ledger.LedgerRow], *, tx_ids: Sequence[str], every: bool,
                now: datetime) -> tuple[Report, Ask]:
    """What ``transactions ack`` would acknowledge, and the word that confirms it (D14, D35).
    The missing records stay missing: the replays that read them again are a ``!`` first."""
    many = len(incomplete) != 1
    missing = sum(r.missing for r in incomplete)
    check = Check("warn", "missing", f"{missing:,} record{'s' if missing != 1 else ''} of "
                  f"{'these transactions' if many else 'this transaction'} never arrived; acknowledged, status "
                  "stops naming them and the records stay missing",
                  "read them again first (a record already applied loses to a newer change)",
                  commands=replay_commands(incomplete))
    # As show_lines lays them out: the tables on a line of their own, so that a row fits 76 columns (S27).
    width = max(len(r.tx_id) for r in incomplete[:10])
    lines: list[str] = []
    for r in incomplete[:10]:
        lines += prose_lines(f"{_of(r)} · first arrived "
                             f"{when(r.first_arrival_at, now)}", indent=0, hang=width + 4, width=76,
                             lead=f"  {r.tx_id:<{width}}  ")
        lines += prose_lines(f"tables: {', '.join(r.table_keys) or '-'}", indent=width + 4, hang=width + 12,
                             width=76)
    if len(incomplete) > 10:
        lines.append(f"  … {len(incomplete) - 10} more")
    report = Report(command="admin transactions ack", config="", checks=[check],
                    verdict=f"transactions ack would acknowledge {len(incomplete)} incomplete "
                            f"transaction{'s' if many else ''}",
                    sections=[("", lines)], data={"would_acknowledge": [r.tx_id for r in incomplete]},
                    verbose_option=False, json_option=False)
    chosen = ("--all",) if every else tuple(w for tx in tx_ids for w in ("--tx", tx))
    ask = Ask("yes", confirm_question("yes", f"acknowledge {'them' if many else 'it'}"),
              (dfr("admin", "transactions", "ack", *chosen, "--yes"),), again=(dfr("admin", "transactions", "ack", *chosen),))
    return report, ask


def run_ledger_ack(cfg: ReplicatorConfig, services: Services, *, tx_ids: Sequence[str], ack_all: bool,
                   out: TextIO, yes: bool = False, stdin: TextIO = sys.stdin, color: bool = False) -> int:
    """Incomplete transactions become ``acked``. Without --yes it previews them: in a terminal it
    asks for ``yes``, without one it says what it would do and the command with --yes (exit 2, the
    leaf's ``previewed_exit``)."""
    if bool(tx_ids) == ack_all:
        raise ConfigError("give either --tx TX_ID (repeatable) or --all", action="list them first",
                          commands=(transactions_show_command(),))
    db = services.open_target(cfg)
    try:
        schema.require_current(db)
        chosen: Optional[list[str]] = None if ack_all else list(tx_ids)
        if not yes:
            wanted = set(tx_ids)
            incomplete = [r for r in ledger.show(db, ["incomplete"], limit=1_000_000)
                          if ack_all or r.tx_id in wanted]
            db.rollback()
            if not incomplete:
                out.write(state_line("nothing to do", "no " + ("" if ack_all else "such ") + "incomplete transaction",
                                     color=color) + "\n")
                return ExitCode.OK
            report, ask = ack_preview(incomplete, tx_ids=list(dict.fromkeys(tx_ids)), every=ack_all,
                                      now=datetime.now(timezone.utc))
            outcome = preview_then_ask(report, ask, yes=False, out=out, stdin=stdin, color=color)
            if outcome == "previewed":
                # Nothing changed, exit 2 (the benchmark review of 2026-12-09, rank 10; it was 0, S5).
                return surface.find(("admin", "transactions", "ack")).previewed_exit
            if outcome != "go":
                activity.note("declined at the prompt")
                return ExitCode.OK
            chosen = [r.tx_id for r in incomplete]          # the ones shown and confirmed
        changed = ledger.ack(db, chosen)
        db.commit()
    finally:
        db.close()
    out.write(state_line("done", f"{count(changed, 'incomplete transaction')} acknowledged", color=color) + "\n")
    if tx_ids and changed < len(set(tx_ids)):
        # A row under line 1 (conventions §2), wrapped at 76 (the review of 2026-12-08, R7-integration).
        out.write(look_row("some were not incomplete (already complete, acknowledged or unknown)", color=color) + "\n")
    return ExitCode.OK
