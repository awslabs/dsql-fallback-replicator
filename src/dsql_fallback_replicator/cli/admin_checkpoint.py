# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin checkpoint [reset | replay]`` (requirements 7-5, 7-6, 7-13, 19-16; design §13 runbook).

- ``admin checkpoint`` alone (``show``, S21; ``checkpoint show`` its old name): every shard's
  position, last change time, last commit, and a pending reset; ``--verbose`` each shard's
  sequence number, parents and lease owner, which only ``--json`` had (the 2026-12-07 output
  review, CRIT-08). It only reads.
- ``reset``: where shards start reading again. Refuses while replication is on. Without
  ``--yes`` it previews; in a terminal it then asks for ``yes`` (D14, D35), without one it exits
  2. The shards are taken
  from Kinesis (ListShards): with ``--all``, rows of shards no longer in the stream are removed.
  ``--accept-stream-replaced`` also records the current CDC / Kinesis stream as this state
  store's stream (7-13); it needs ``--all``. The reset is noted (``init_record.note_reset``) with
  whether replication had started before it. A reset never clears watermarks: records read
  again lose to newer changes already applied.
- ``replay``: read a range from Kinesis again and apply it through the normal path
  (``side_writer``). Checkpoints do not move. It reads the range first and shows how many
  records it would apply again, then asks ``Type yes to apply them again`` (§7.5); ``--yes`` (and
  an in-process caller, ``GO``) asks nothing; without a terminal and without ``--yes`` it shows
  the count and exits 2 (S5). It reads the range a second time to apply it.
"""

from __future__ import annotations

import dataclasses
import json
import sys
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, TextIO

from .. import activity, timeinput
from ..apply.batch import BufferedRecord
from ..config.model import ReplicatorConfig
from ..errors import ConfigError, ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.pk import canonical_pk
from ..meta import checkpoint, init_record, lease, schema, stream_identity
from ..record.envelope import ChangeRecord, EnvelopeError, parse_record
from ..runnable import Command, checkpoint_show_command, dfr, dlq_list_command, rebuild_after_stream_replaced_commands
from ..services import Services
from ..source import scan
from ..source.aws import find_cdc_stream
from ..source.kinesis import IteratorPosition, KinesisRecord
from ..source.retention import CLOCK_MARGIN, ShardProgress
from ..target.db import TargetDb
from . import prompt, surface
from .output import GLUE, Check, count, format_duration, listed, look_row, next_block, prose_lines, state_line, when
from .prompt import GO, Gate, confirm_question
from .report import Fact, Report, print_report, render_json
from .side_writer import SideWriter, Totals, side_writer

# A frozen target's closing sentence: nothing to start (V2-10 a). No guide citation on a screen
# (the 2026-12-18 redesign, conventions §9 Rule 50); the document's next.note keeps it.
_FROZEN_CLOSING = "nothing to start while replication is frozen by rollback"

BATCH_ROWS = 500
WIDTH = 76                              # every line of the screens (S27)


def _time(value: Optional[datetime], now: datetime) -> str:
    return when(value, now) if value is not None else "-"


def _moment(text: str, option: str, same: Callable[[str], Command]) -> datetime:
    """``text`` read with the one time grammar (``timeinput.moment``, STYLE rule 38), for an
    in-process caller: the command line has it checked already (``main._time_option``). A time with
    no timezone is refused with ``same(the time in UTC)`` as its next: the same command, without
    ``--yes``."""
    try:
        return timeinput.moment(text, option)
    except timeinput.TimeRefused as refused:
        if refused.suggestion is None:
            raise
        raise ConfigError(refused.what, action=timeinput.SAME_IN_UTC, commands=(same(refused.suggestion),)) from None


# --------------------------------------------------------------------------- show (7-5)


def run_show(cfg: ReplicatorConfig, services: Services, *, out: TextIO, as_json: bool = False,
             verbose: bool = False) -> int:
    db = services.open_target(cfg)
    try:
        schema.require_current(db)
        rows = checkpoint.rows(db)
        db.rollback()
    finally:
        db.close()
    now = datetime.now(timezone.utc)
    if as_json:
        out.write(json.dumps({"schema_version": 1, "shards": [{
            "shard_id": r.shard_id, "parents": list(r.parent_shard_ids), "sequence_number": r.sequence_number,
            "last_change_at": _from_ns(r.last_ts_ns), "last_arrival_at": r.last_arrival_at,
            "caught_up_at": r.caught_up_at, "closed": r.closed, "lease_owner": r.lease_owner,
            "committed_at": r.committed_at, "reset_position": r.reset_position, "reset_at": r.reset_at,
        } for r in rows]}, indent=2, default=lambda v: v.isoformat() if isinstance(v, datetime) else str(v)) + "\n")
        return ExitCode.OK
    if not rows:
        out.write(state_line("not yet", "the replicator has not listed the shards") + "\n")
        return ExitCode.OK
    shown = "\n".join(show_lines(rows, now, verbose=verbose)) + "\n"
    # The record keeps the full rendering (the 2026-12-18 redesign, decision 1): the sequence
    # numbers and lease owners --verbose adds.
    activity.show(out, shown, full=None if verbose else "\n".join(show_lines(rows, now, verbose=True)) + "\n")
    return ExitCode.OK


def _caught_up(r: checkpoint.CheckpointRow) -> bool:
    """The reader reached the stream tip after the last record it read arrived, as of its last
    commit: everything that arrived before then is applied."""
    return r.caught_up_at is not None and (r.last_arrival_at is None or r.caught_up_at >= r.last_arrival_at)


def _ago(moment: Optional[datetime], now: datetime) -> str:
    """A moment as the clock read it and its age (``05:01 UTC (3m ago)``, another day's with its
    date: ``output.when``), next to the ages it showed alone (the benchmark review of 2026-12-09,
    other10: a person could not give one back to ``reset --to``)."""
    return when(moment, now) if moment is not None else "never"


def show_lines(rows: Sequence[checkpoint.CheckpointRow], now: datetime, *, verbose: bool = False) -> list[str]:
    """A summary, then one line per shard: open ones first, where each stands. Sequence numbers,
    parents and lease owners with ``verbose`` (C17; --json has them too), which the record keeps
    (no ``More:`` line: the 2026-12-18 redesign). Line 1 is the counts alone, one line (the
    2026-12-18 skeleton); with ``verbose`` the newest change and the last commit follow them, the
    summary wrapped at column 0, never at the shards' indent, where its second line read as a
    shard (CRIT-08)."""
    open_rows = [r for r in rows if not r.closed]
    behind = [r for r in open_rows if r.sequence_number and not _caught_up(r)]
    newest = max((r.last_ts_ns for r in rows if r.last_ts_ns is not None), default=None)
    committed = max((r.committed_at for r in rows if r.committed_at is not None), default=None)
    head = [f"{len(open_rows)} open", f"{len(rows) - len(open_rows)} closed"]
    if any(r.sequence_number for r in open_rows):
        head.append(f"{len(behind)} not caught up" if behind else "all caught up")
    times = []
    if newest is not None:
        times.append(f"newest change {_ago(_from_ns(newest), now)}")
    if committed is not None:
        times.append(f"last commit {_ago(committed, now)}")
    summary = " · ".join(part.replace(" ", GLUE) for part in head) + (
        "; " + " · ".join(part.replace(" ", GLUE) for part in times) if times else "")
    lines = (prose_lines(f"shards: {summary}", indent=0, hang=0, width=WIDTH) if verbose else
             ["shards: " + " · ".join(head)])
    width = max(len(r.shard_id) for r in rows)
    room = WIDTH - width - 4
    for r in sorted(rows, key=lambda r: (r.closed, r.shard_id)):
        # Each part whole on a line where it fits (``last change`` with its time; batch D, other10).
        state = " · ".join(part.replace(" ", GLUE) if len(part) <= room else part
                           for part in _shard_state(r, now).split(" · "))
        lines += prose_lines(state, indent=0, hang=width + 4, width=WIDTH, lead=f"  {r.shard_id:<{width}}  ")
        if verbose:
            # At indent 4: a 56-digit sequence number fits 76 columns there.
            lines += [f"    sequence {r.sequence_number or '-'}",
                      *prose_lines(f"parents {', '.join(r.parent_shard_ids) or 'none'} · lease owner "
                                   f"{r.lease_owner or 'none'}", indent=4, hang=6, width=WIDTH)]
    return lines


def _shard_state(r: checkpoint.CheckpointRow, now: datetime) -> str:
    if r.closed:
        return "closed · read to the end"
    if r.reset_position:
        where = "the oldest record" if r.reset_position == checkpoint.TRIM_HORIZON else _time(r.reset_at, now)
        return f"reset · starts at {where}"
    if not r.sequence_number:
        return "not read yet · starts where baseline.start says"
    state = f"caught up {_ago(r.caught_up_at, now)}" if _caught_up(r) else \
        f"reading · last record arrived {_ago(r.last_arrival_at, now)}"
    return state + (f" · last change {_ago(_from_ns(r.last_ts_ns), now)}" if r.last_ts_ns is not None else "")


def _from_ns(ts_ns: Optional[int]) -> Optional[datetime]:
    return datetime.fromtimestamp(ts_ns / 1e9, timezone.utc) if ts_ns is not None else None


# --------------------------------------------------------------------------- reset (7-6, 7-13)


def reset_command(shards: Sequence[str], all_shards: bool, to_timestamp: Optional[str], *, accept: bool,
                  yes: bool, more: Sequence[str] = ()) -> Command:
    """``dfr admin checkpoint reset`` as given: the shards, ``--to``, ``--accept-stream-replaced``."""
    which = ["--all"] if all_shards else [word for shard in shards for word in ("--shard", shard)]
    return dfr("admin", "checkpoint", "reset", *which, "--to", to_timestamp or "oldest",
               *(["--accept-stream-replaced"] if accept else []), *(["--yes"] if yes else []), *more)


def run_reset(cfg: ReplicatorConfig, services: Services, *, shards: Sequence[str], all_shards: bool,
              to: Optional[str], to_timestamp: Optional[str], yes: bool, acknowledge_stream_replaced: bool,
              out: TextIO, as_json: bool = False, verbose: bool = False, stdin: TextIO = sys.stdin,
              interactive: Optional[bool] = None, color: bool = False) -> int:
    """Without ``yes``: the preview; in a terminal it asks for ``yes`` (D35), without one (or with
    ``--json``) it exits 2 with the command and ``--yes`` (D14; the benchmark review of 2026-12-09,
    rank 10: it was 0). ``interactive`` None: judged from ``stdin`` and ``out``.
    ``color``: the screens' labels, marks and commands painted (the review of 2026-12-08)."""
    if bool(shards) == all_shards:
        raise ConfigError("give either --shard ID (repeatable) or --all")
    if (to is None) == (to_timestamp is None):
        raise ConfigError("give either --to oldest or --to TIME")
    if acknowledge_stream_replaced and not all_shards:
        raise ConfigError("--accept-stream-replaced needs --all: every checkpoint belongs to the old stream")
    position = checkpoint.TRIM_HORIZON if to is not None else checkpoint.AT_TIMESTAMP
    start = _moment(to_timestamp, "--to", lambda utc: reset_command(
        shards, all_shards, utc, accept=acknowledge_stream_replaced, yes=False)) if to_timestamp is not None else None

    kinesis = services.kinesis(cfg)
    listed = kinesis.list_shards()
    info = services.aws.kinesis_stream(cfg.source.kinesis_stream_arn)
    now = datetime.now(timezone.utc)
    if start is not None:
        oldest = now - timedelta(hours=info.retention_hours) + CLOCK_MARGIN
        if start > now:
            raise ConfigError(f"--to {to_timestamp} is in the future")
        if start < oldest:
            raise ReplicatorError(
                f"--to {to_timestamp} is older than the Kinesis retention ({info.retention_hours}h)",
                why="records from that time may already be gone; the reset would hide the gap",
                action="reset to the oldest record Kinesis holds instead, start replication, then make every table "
                       "equal to DSQL",
                commands=(reset_command(shards, all_shards, None, accept=acknowledge_stream_replaced, yes=False),
                          dfr("start"), dfr("admin", "resync", "--all")))
    by_id = {s.shard_id: s for s in listed}
    unknown = sorted(set(shards) - set(by_id))
    if unknown:
        raise ReplicatorError(f"not in the stream: {', '.join(unknown)}",
                              action="these are the shards it has (ListShards lists the stream's current shards)",
                              commands=(checkpoint_show_command(),))
    config = _config_label(cfg)

    db = services.open_target(cfg, admin=True)
    try:
        schema.require_current(db)
        state = _not_replicating(db)
        stored = stream_identity.read_identity(db)
        db.rollback()
        if cfg.source.cdc_stream_id is None:
            # Left out of the file: a replaced stream is found by its Kinesis stream, as init finds
            # it; otherwise the recorded one stays.
            if acknowledge_stream_replaced:
                cfg = cfg.with_cdc_stream(find_cdc_stream(services.aws, cfg.source.cluster_id,
                                                          cfg.source.kinesis_stream_arn).stream_id)
            elif stored is not None:
                cfg = cfg.with_cdc_stream(stored.cdc_stream_id)
        expected = stream_identity.expected_identity(cfg, info)
        error = stream_identity.mismatch_error(stored, expected) if stored is not None else None
        replaced = False
        if error is not None:
            same_setup = (stored is not None and stored.dsql_cluster_id == expected.dsql_cluster_id
                          and stored.target_engine == expected.target_engine)
            if not (acknowledge_stream_replaced and same_setup):
                raise error
            replaced = True
        record_streams = replaced or (acknowledge_stream_replaced and stored is None)

        targets = listed if all_shards else [by_id[s] for s in shards]
        progress = checkpoint.load_progress(db)
        db.rollback()
        if not yes:
            preview = preview_report(targets, progress, start, replaced=record_streams,
                                     streams=(getattr(stored, "cdc_stream_id", None),
                                              getattr(expected, "cdc_stream_id", None)),
                                     retention_hours=info.retention_hours, now=now, config=config)
            preview.more_command = reset_command(shards, all_shards, to_timestamp,
                                                 accept=acknowledge_stream_replaced, yes=False, more=("--verbose",))
            ask = prompt.Ask("yes", confirm_question("yes", "reset them"),
                             (reset_command(shards, all_shards, to_timestamp, accept=acknowledge_stream_replaced,
                                            yes=True),),
                             again=(reset_command(shards, all_shards, to_timestamp, accept=acknowledge_stream_replaced,
                                                  yes=False),))
            if as_json:
                document = render_json(dataclasses.replace(
                    preview, verdict=f"{prompt.DRY_RUN}; {preview.verdict_line}",
                    next_note=prompt.confirmed_note(ask),
                    next=tuple(dataclasses.replace(command, confirmed=True) for command in ask.with_flag),
                    exit_code=_reset_previewed()))
                out.write(json.dumps(document, indent=2, default=str) + "\n")
                return _reset_previewed()
            outcome = prompt.preview_then_ask(preview, ask, yes=False, out=out, stdin=stdin, verbose=verbose,
                                              interactive=interactive, color=color)
            if outcome == "previewed":
                return _reset_previewed()
            if outcome != "go":
                return ExitCode.OK
            state = _not_replicating(db)      # replication may have started while the question waited
        # Whether replication had started, before the reset makes every shard read as not consumed.
        started_before = init_record.replication_started(db)
        made_at = _db_now(db)
        reset_at = start if start is not None else made_at
        removed = checkpoint.remove_except(db, by_id) if all_shards else 0
        for shard in targets:
            checkpoint.reset(db, shard, position, reset_at)
        # In the reset's transaction: init and the start judgement read it with the checkpoints.
        init_record.note_reset(db, started_before=started_before, at=made_at)          # commits
        if record_streams:
            d = db.dialect
            db.execute(f"DELETE FROM {d.meta('stream_identity')}")
            stream_identity.record_identity(db, expected)          # commits
    finally:
        db.close()

    report = done_report(targets, start, removed=removed, streams=expected if record_streams else None,
                         frozen=state.frozen_at is not None, config=config)
    if as_json:
        document = render_json(report)
        document["data"] = {"shards": [s.shard_id for s in targets], "position": position,
                            "reset_at": reset_at.isoformat(), "removed": removed, "streams_recorded": record_streams,
                            "replication_started_before": started_before}
        out.write(json.dumps(document, indent=2, default=str) + "\n")
    else:
        print_report(report, out, verbose=verbose, color=color, title=verbose and bool(config))
    return ExitCode.OK


def _not_replicating(db: TargetDb) -> lease.LeaseState:
    """The lease, read; a reset is refused while replication is on (the replicator holds the
    lease)."""
    state = lease.read_state(db)
    db.rollback()
    if state.held and state.frozen_at is None:
        raise ReplicatorError("checkpoint reset refused: replication is on",
                              why=f"the lease is held by {state.owner_id}",
                              action="stop replication first, then reset", commands=(dfr("stop"),))
    return state


def _config_label(cfg: ReplicatorConfig) -> str:
    """The configuration's file, for the --verbose title, when this process loaded ``cfg`` from one."""
    from ..config import last_loaded

    loaded = last_loaded()
    return str(loaded.path) if loaded is not None and loaded.config is cfg else ""


def _count(n: int, one: str, many: str) -> str:
    return count(n, one, many)


def _oldest(retention_hours: int, now: datetime) -> str:
    return f"the oldest record Kinesis holds (about {when(now - timedelta(hours=retention_hours), now, ago=False)})"


def preview_report(targets: Sequence[Any], progress: dict[str, ShardProgress], start: Optional[datetime], *,
                   replaced: bool, streams: tuple[Optional[str], Optional[str]] = (None, None),
                   retention_hours: int = 24, now: Optional[datetime] = None, config: str = "") -> Report:
    """What the reset would do, before anything changes: where the shards move, and which skip
    changes for good (a move forward) rather than read them again (a move back, harmless under
    last-writer-wins). Each shard's line is in the shards item's details (--verbose)."""
    now = now or datetime.now(timezone.utc)
    where = _oldest(retention_hours, now) if start is None else when(start, now)
    n = len(targets)
    checks: list[Check] = []
    if replaced:
        old, new = streams
        checks.append(Check("warn", "stream", f"the recorded streams become {old} → {new}" if old and old != new
                            else f"the current streams are recorded: CDC {new}"))
        checks.append(Check("warn", "shards", f"{_count(n, 'shard starts', 'shards start')} at {where}: the old "
                            "stream's positions do not apply"))
        return Report(command="admin checkpoint reset", config=config, checks=checks,
                      verdict=f"checkpoint reset would move {_count(n, 'shard', 'shards')} to the new stream",
                      data={"shards": [s.shard_id for s in targets]})
    lines: list[str] = []
    forward: list[str] = []
    width = max((len(s.shard_id) for s in targets), default=0)
    for shard in targets:
        now_at, note = _position(progress.get(shard.shard_id))
        if start is None:
            what = ("no position yet: starts at the oldest record Kinesis holds" if now_at is None
                    else "moves back to the oldest record Kinesis holds: changes since then are read again; "
                         "those already applied are skipped")
        elif now_at is None:
            what = f"no position yet: starts at {when(start, now)}"
        elif start > now_at:
            forward.append(f"{shard.shard_id} ({format_duration((start - now_at).total_seconds())})")
            what = (f"moves forward {format_duration((start - now_at).total_seconds())}: changes that arrived "
                    f"{when(now_at, now, ago=False)} to {when(start, now, ago=False)} are NOT applied")
        else:
            what = (f"moves back {format_duration((now_at - start).total_seconds())}: read again from "
                    f"{when(start, now, ago=False)}; changes already applied are skipped")
        lines.append(f"{shard.shard_id:<{width}}  " + (f"{note.strip(' ()')}; {what}" if note else what))
    checks.append(Check("warn", "shards", "\n".join([f"{_count(n, 'shard moves', 'shards move')} to {where}",
                                                     *lines])))
    if forward:
        checks.append(Check("warn", "skipped", f"{listed(forward, 10)} "
                            f"{'move' if len(forward) > 1 else 'moves'} forward: the changes that arrived in between "
                            "are never applied"))
    return Report(command="admin checkpoint reset", config=config, checks=checks,
                  verdict=f"checkpoint reset would move {_count(n, 'shard', 'shards')}",
                  data={"shards": [s.shard_id for s in targets], "forward": len(forward)})


def done_report(targets: Sequence[Any], start: Optional[datetime], *, removed: int, streams: Optional[Any],
                frozen: bool, config: str = "") -> Report:
    """After the reset: what moved, and what to run next. On a frozen target nothing is to start:
    the target belongs to the application (D95), and no then: block follows a stream replacement
    (D48)."""
    now = datetime.now(timezone.utc)
    where = "the oldest record Kinesis holds" if start is None else when(start, now)
    n = len(targets)
    checks = [Check("info", "shards", ", ".join(s.shard_id for s in targets), verbose=True)]
    if removed:
        checks.append(Check("info", "removed", f"{_count(removed, 'checkpoint', 'checkpoints')} of shards no longer "
                            "in the stream", verbose=True))
    if streams is not None:
        checks.append(Check("ok", "stream", f"recorded the current streams: CDC {streams.cdc_stream_id}, Kinesis "
                            f"{streams.kinesis_arn} (created {when(streams.kinesis_created_at, now, ago=False)})"))
    verdict = f"reset {_count(n, 'shard', 'shards')}: {'it starts' if n == 1 else 'they start'} at {where}"
    # Line 1 on the screen (the 2026-12-18 redesign: a lead, no command name); the verdict is the JSON's.
    starts = f"{_count(n, 'shard', 'shards')} reset; {'it starts' if n == 1 else 'they start'} at {where}"
    state = state_line("done", [f"{starts}; the current streams are recorded", starts] if streams is not None
                       else starts, record=False)
    if streams is not None:
        verdict += "; the current streams are recorded"
    following: tuple[Command, ...] = ()
    closing: Optional[str] = None
    label: Optional[str] = None
    if frozen:
        # The way back to replicating, reloads included, is the runbook's, not a next step here:
        # a closing sentence and no next: (V2-10 a); the document's next.note is as it was.
        note = "nothing to start: replication is frozen by rollback (runbook, Returning to DSQL after a rollback)"
        closing = _FROZEN_CLOSING
    elif streams is not None:
        note = ("start replication, then make every table equal to DSQL (changes between the two streams never "
                "arrived)")
        following = rebuild_after_stream_replaced_commands()[1:]
        # The screen's next: is one line, its first step (the 2026-12-18 skeleton); the reload
        # after it is a row to see, with its command, as after a reset to the oldest record.
        label = "start replication"
        checks.append(Check("warn", "changes", "changes between the two streams never arrived",
                            "make every table equal to DSQL once replication is on", following[1:]))
    else:
        if start is None:
            checks.append(Check("warn", "changes", "changes that left Kinesis before its oldest record are not read "
                                "again", "if any may be missing, make every table equal to DSQL once replication is "
                                "on", (dfr("admin", "resync", "--all"),)))
        note, following = "start replication", (dfr("start"),)
    # No More line: the command again would reset again (it previews first); --verbose still works.
    return Report(command="admin checkpoint reset", config=config, checks=checks, verdict=verdict, next_note=note,
                  next=following, verbose_option=False, closing=closing, state=state, next_label=label)


def _position(progress: Optional[ShardProgress]) -> tuple[Optional[datetime], str]:
    """Where a shard reads from now, and a note: its last arrival read (closed shards too), or
    the start of a reset not applied yet."""
    if progress is None:
        return None, ""
    if progress.sequence_number is None and progress.reset_position is not None:
        if progress.reset_position == checkpoint.AT_TIMESTAMP and progress.reset_at is not None:
            return progress.reset_at, " (an earlier reset, not applied yet)"
        return None, " (an earlier reset to the oldest record, not applied yet)"
    known = [t for t in (progress.last_arrival_at, progress.caught_up_at) if t is not None]
    return (max(known) if known else None), (" (closed)" if progress.closed else "")


def _db_now(db: TargetDb) -> datetime:
    from ..target.db import as_utc

    row = db.fetchone(f"SELECT {db.dialect.now}")
    db.rollback()
    assert row is not None
    moment = as_utc(row[0])
    assert moment is not None
    return moment


# --------------------------------------------------------------------------- replay (19-16)


def replay_command(*, shard: Optional[str], from_seq: Optional[str], to_seq: Optional[str],
                   table: Optional[str], pk: Sequence[str], since: Optional[str], yes: bool = False) -> Command:
    """``dfr admin checkpoint replay`` as given: the range, or the table, its keys and the time.
    ``yes``: with ``--yes``, for the non-terminal preview's ``next:`` (confirmed there, S4)."""
    if shard is not None:
        words = ["--shard", shard, "--from", str(from_seq), "--to", str(to_seq)]
    else:
        words = ["--table", str(table), *[w for value in pk for w in ("--pk", value)], "--since", str(since)]
    return dfr("admin", "checkpoint", "replay", *words, *(["--yes"] if yes else []))


def _previewed() -> int:
    """The replay's exit without a terminal and without --yes (S5): it applied at once before."""
    return surface.find(("admin", "checkpoint", "replay")).previewed_exit


def _reset_previewed() -> int:
    """The reset's exit without a terminal and without --yes (or with --json): 2, nothing changed
    (the benchmark review of 2026-12-09, rank 10; it was 0, S5)."""
    return surface.find(("admin", "checkpoint", "reset")).previewed_exit


def replay_preview(report: dict[str, Any], *, scope: str, by_key: bool, keyed: bool) -> Report:
    """What the replay would apply again, counted before anything is written (§7.5): the records
    read, those of the table or key, those already in the DLQ (not replayed) and the chunked ones
    a table replay skips."""
    would = int(report["would_apply"])
    checks: list[Check] = []
    if report["already_dead_lettered"]:
        checks.append(Check("info", "in the DLQ", f"{report['already_dead_lettered']:,} already dead-lettered: not "
                            "replayed here", "they are replayed from the DLQ", (dfr("admin", "dlq"),)))
    if report["chunked_skipped"]:
        checks.append(Check("warn", "chunked", f"{count(report['chunked_skipped'], 'chunked record')} skipped: "
                            "their key is inside the fragments; replay the shard range instead"))
    read = f"{report['read']:,} record{'s' if report['read'] != 1 else ''} read"
    if by_key:
        read += f", {report['matched']:,} of the {'key' if keyed else 'table'}"
    facts = [Fact("read", read), Fact("how", "through the normal path: last-writer-wins skips a record whose key has "
                                      "a newer change applied; checkpoints do not move")]
    return Report(command="admin checkpoint replay", config="", checks=checks, facts=facts,
                  verdict=f"checkpoint replay would apply {would:,} record{'s' if would != 1 else ''} again "
                          f"({scope}); checkpoints stay",
                  data={"would_apply": would}, verbose_option=False, json_option=False)


def run_replay(cfg: ReplicatorConfig, services: Services, *, shard: Optional[str], from_seq: Optional[str],
               to_seq: Optional[str], table: Optional[str], pk: Sequence[str], since: Optional[str], out: TextIO,
               as_json: bool = False, gate: Gate = GO) -> int:
    """Read the range again and apply it through the normal path. ``GO`` (``--yes``, in-process
    callers): one pass, as before. Otherwise a first pass counts what it would apply, the preview
    shows it, and ``gate`` decides: a terminal asks ``Type yes to apply them again`` (declined:
    exit 0), without one (or with ``--json``, never asked) the preview and exit 2 (S5); confirmed,
    a second pass applies. Nothing to apply: said, nothing asked, exit 0."""
    by_range = shard is not None or from_seq is not None or to_seq is not None
    by_key = table is not None or bool(pk) or since is not None
    if by_range == by_key:
        raise ConfigError("give either --shard ID --from SEQ --to SEQ, or --table SCHEMA.TABLE [--pk VALUE] "
                          "--since TIME")
    if by_range and not (shard and from_seq and to_seq):
        raise ConfigError("a range replay needs --shard, --from and --to")
    if by_key and not (table and since):
        raise ConfigError("a table replay needs --table and --since (and --pk, one per key column, for one key)")
    if by_range and _seq(to_seq) < _seq(from_seq):  # type: ignore[arg-type]
        raise ConfigError("--to is before --from")
    started_at = _moment(since, "--since", lambda utc: replay_command(
        shard=None, from_seq=None, to_seq=None, table=table, pk=pk, since=utc)) if since is not None else None
    if gate.out is None:
        gate = dataclasses.replace(gate, out=out)       # the preview and the question go where the screen goes
    keys = f" key {' | '.join(pk)}" if pk else ""
    scope = (f"shard {shard} {from_seq} … {to_seq}" if by_range
             else f"{table}{keys} since {when(started_at, datetime.now(timezone.utc), ago=False)}")  # type: ignore[arg-type]

    kinesis = services.kinesis(cfg)
    totals = Totals()
    report: dict[str, Any] = {"read": 0, "matched": 0, "already_dead_lettered": 0, "chunked_skipped": 0}
    with side_writer(cfg, services) as writer:
        if gate.mode != "go":
            counted: dict[str, Any] = {**report, "would_apply": 0}
            _pass(writer, kinesis, shard=shard, from_seq=from_seq, to_seq=to_seq, table=table, pk=pk,
                  started_at=started_at, totals=None, report=counted)
            if not counted["would_apply"]:
                return _nothing_to_replay(counted, scope=scope, out=out, as_json=as_json)
            preview = replay_preview(counted, scope=scope, by_key=by_key, keyed=bool(pk))
            ask = prompt.Ask("yes", confirm_question("yes", "apply them again"),
                             (replay_command(shard=shard, from_seq=from_seq, to_seq=to_seq, table=table, pk=pk,
                                             since=since, yes=True),),
                             again=(replay_command(shard=shard, from_seq=from_seq, to_seq=to_seq, table=table, pk=pk,
                                                   since=since),))
            if as_json:
                flagged = tuple(dataclasses.replace(command, confirmed=True) for command in ask.with_flag)
                document = render_json(dataclasses.replace(
                    preview, verdict=f"{prompt.DRY_RUN}; {preview.verdict_line}", next_note=prompt.confirmed_note(ask),
                    next=flagged, exit_code=_previewed()))
                document.update({"schema_version": 1, "previewed": True, **counted})
                out.write(json.dumps(document, indent=2, default=str) + "\n")
                return _previewed()
            outcome = prompt.through(gate, preview, ask)
            if outcome == "declined":
                activity.note("declined at the prompt")
                return ExitCode.OK
            if outcome == "previewed":
                return _previewed()
        _pass(writer, kinesis, shard=shard, from_seq=from_seq, to_seq=to_seq, table=table, pk=pk,
              started_at=started_at, totals=totals, report=report)

    report.update(totals.as_json())
    if as_json:
        out.write(json.dumps({"schema_version": 1, **report}, indent=2) + "\n")
        return ExitCode.OK
    rows = [("records read", f"{report['read']:,}" + (f" ({report['matched']:,} of the {'key' if pk else 'table'})"
                                                       if by_key else "")),
            ("applied", f"{totals.applied:,}"),
            ("already newer", f"{totals.lww_skipped:,} (a later change of the same key is applied; not overwritten)"),
            ("held / dead letter", f"{totals.held:,} / {totals.dead_letters:,}")]
    if report["already_dead_lettered"]:
        rows.append(("in the DLQ already", f"{report['already_dead_lettered']:,} (not replayed here: dfr admin dlq "
                                           "shows them)"))
    if totals.fragments:
        rows.append(("fragments stored", f"{totals.fragments:,} (the replicator reassembles them)"))
    if report["chunked_skipped"]:
        rows.append(("chunked skipped", f"{report['chunked_skipped']:,} (their key is inside the fragments: replay "
                                        "the shard range instead)"))
    if totals.ledger_completed:
        rows.append(("transactions now complete", f"{totals.ledger_completed:,}"))
    # The 2026-12-18 skeleton: line 1 the result, a ! row only for what needs a look, one next:;
    # the scope and every count are the record's (the full rendering).
    applied = count(totals.applied, "record")
    first = state_line("done", [f"{applied} applied again of {report['read']:,} read; checkpoints unchanged",
                                f"{applied} applied again; checkpoints unchanged"])
    full = [first, *prose_lines(scope, indent=2, hang=4, width=WIDTH)]
    for label, value in rows:
        full += prose_lines(value, indent=0, hang=21, width=WIDTH, lead=f"  {label:<18} ")
    looks, step = [], None
    letters = totals.dead_letters + report["already_dead_lettered"]
    if totals.held:
        # One line at "  ! " up to 100 records ("still" made it 79 columns at 1 record).
        looks.append(f"{count(totals.held, 'record')} held (a UNIQUE value is taken; the replicator retries them)")
        step = ("see them", (dfr("status", "--verbose"),))
    if letters:
        looks.append(f"{count(letters, 'record')} in the dead-letter queue")
        step = step or ("see the dead letters", (dlq_list_command(),))
    if report["chunked_skipped"]:
        looks.append(f"{count(report['chunked_skipped'], 'chunked record')} skipped: replay the shard range instead")
    screen = [first, *(look_row(text) for text in looks)]
    tail = ["", *next_block(step[0], step[1])] if step else []
    activity.show(out, "\n".join(screen + tail) + "\n", full="\n".join(full + tail) + "\n")
    return ExitCode.OK


def _nothing_to_replay(counted: dict[str, Any], *, scope: str, out: TextIO, as_json: bool) -> int:
    """No record of the range is to be applied again: nothing to ask, nothing changed."""
    if as_json:
        out.write(json.dumps({"schema_version": 1, "previewed": False, **counted}, indent=2) + "\n")
        return ExitCode.OK
    read = counted["read"]
    lines = [state_line("nothing to do", f"no record to apply again ({read:,} record{'s' if read != 1 else ''} read)"),
             *prose_lines(scope, indent=2, hang=4, width=WIDTH)]
    # What was left out, and where it is replayed from instead: otherwise "no record" hides it.
    if counted["already_dead_lettered"]:
        lines += prose_lines(f"{counted['already_dead_lettered']:,} already dead-lettered: they are replayed from "
                             f"the DLQ ({dlq_list_command().text} shows them)", indent=2, hang=4, width=WIDTH)
    if counted["chunked_skipped"]:
        lines += prose_lines(f"{count(counted['chunked_skipped'], 'chunked record')} skipped: their key is inside "
                             "the fragments; replay the shard range instead", indent=2, hang=4, width=WIDTH)
    out.write("\n".join(lines) + "\n")
    return ExitCode.OK


def _pass(writer: SideWriter, kinesis: Any, *, shard: Optional[str], from_seq: Optional[str], to_seq: Optional[str],
          table: Optional[str], pk: Sequence[str], started_at: Optional[datetime], totals: Optional[Totals],
          report: dict[str, Any]) -> None:
    """One read of the range (``shard``) or of the table since ``started_at``. ``totals``: apply
    the records into it; None: only count what would be applied (``report["would_apply"]``)."""
    if shard is not None:
        assert from_seq and to_seq
        last = _seq(to_seq)
        position = IteratorPosition("AT_SEQUENCE_NUMBER", sequence_number=from_seq)
        stop = {"past": False}
        pending: list[BufferedRecord] = []
        for record in scan.read(kinesis, shard, position, should_stop=lambda: stop["past"]):
            if _seq(record.sequence_number) > last:
                stop["past"] = True
                break
            report["read"] += 1
            pending.append(_entry(record))
            if len(pending) >= BATCH_ROWS:
                _flush(writer, shard, pending, totals, report)
        _flush(writer, shard, pending, totals, report)
        return
    assert table and started_at
    wanted = canonical_pk(list(pk)) if pk else None
    for one in kinesis.list_shards():
        pending = []
        for record in scan.read(kinesis, one.shard_id, IteratorPosition.at_timestamp(started_at)):
            report["read"] += 1
            entry = _entry(record)
            if _matches(writer, one.shard_id, entry, table, wanted, report):
                pending.append(entry)
                if len(pending) >= BATCH_ROWS:
                    _flush(writer, one.shard_id, pending, totals, report)
        _flush(writer, one.shard_id, pending, totals, report)


def _seq(value: str) -> int:
    try:
        return int(value)
    except ValueError:
        raise ConfigError(f"{value!r} is not a Kinesis sequence number") from None


def _entry(record: KinesisRecord) -> BufferedRecord:
    return BufferedRecord(record.sequence_number, record.arrival, record.data)


def _matches(writer: Any, shard_id: str, entry: BufferedRecord, table: str, wanted: Optional[str],
             report: dict[str, Any]) -> bool:
    """A record of ``table`` (DSQL name), and of the key ``wanted`` when one is given."""
    try:
        record = parse_record(entry.data)
    except EnvelopeError:
        return False
    if not isinstance(record, ChangeRecord) or record.source.table_key != table:
        return False
    if record.type == "chunked":
        report["chunked_skipped"] += 1
        return False
    batch = writer.batch(shard_id, [entry])
    if wanted is None or any(row.pk == wanted for row in batch.rows):
        report["matched"] += 1
        return True
    return False


def _flush(writer: Any, shard_id: str, pending: list[BufferedRecord], totals: Optional[Totals],
           report: dict[str, Any]) -> None:
    """Apply the records not in the DLQ already; ``totals`` None: count them as ``would_apply``."""
    if not pending:
        return
    known = _dead_lettered(writer.db, shard_id, [e.sequence_number for e in pending])
    entries = [e for e in pending if e.sequence_number not in known]
    report["already_dead_lettered"] += len(pending) - len(entries)
    pending.clear()
    if not entries:
        return
    if totals is None:
        report["would_apply"] += len(entries)
    else:
        writer.apply(writer.batch(shard_id, entries), totals)


def _dead_lettered(db: TargetDb, shard_id: str, sequences: Sequence[str]) -> set[str]:
    """Records already in the DLQ: replaying them here would dead-letter them twice."""
    if not sequences:
        return set()
    rows = db.fetchall(f"SELECT sequence_number FROM {db.dialect.meta('dlq')} WHERE shard_id = %s AND "
                       f"sequence_number IN ({', '.join(['%s'] * len(sequences))})", [shard_id, *sequences])
    db.rollback()
    return {str(r[0]) for r in rows}
