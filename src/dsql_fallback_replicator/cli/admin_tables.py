# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin resync`` and the session it shares with ``verify`` (requirements 12-1~6, 13-1~7;
design §8, §12; D42, D43, D45, D46). ``verify`` itself is in ``verify_cmd``.

Both read DSQL directly, with the replicator's DSQL role, and use a mapping derived from a fresh
DSQL catalog and the live target catalog (the DSQL tables known at the first init are kept, so
new tables are still reported as ``unmapped-new``). Neither needs the lease: snapshot writes go
through last-writer-wins and are safe while replication is on (design §12); a rollback freeze
stops both.

The resync, in order:

- **Where it runs (D46).** In a terminal, through the wrapper (as root, with systemd), it gets
  its preview from a child run as the service user, asks ``Type yes``, and starts the transient
  unit ``dsql-fallback-replicator-resync``, which runs ``admin resync … --yes --foreground`` as
  dfr; the command returns at once and ``dfr status`` follows it. Without a terminal (or with
  ``--json``) it previews and exits 2, nothing changed (the benchmark review of 2026-12-09, rank
  10; it was 0), or with ``--yes`` runs here, in the foreground, so a script waits for its result. As
  root it first runs itself again as dfr: a resync never runs as root. Without systemd, or with
  ``--foreground``, a terminal's resync runs here too. One resync runs at a time.
- **The replicator's mapping first (D42).** It writes a table only with the mapping the
  replicator applies the changes after it with: it compares the fingerprints, asks the replicator
  to refresh, and waits up to two minutes; then it refuses with ``dfr start`` (it restarts
  replication that is on after checking, S8).
- **Resume (D43).** An interrupted table is resumed only while that is still correct
  (``snapshot_progress.resume_blockers``); otherwise it is reloaded from the start, and the
  preview says why. When every chosen table belongs to one interrupted resync, it takes that
  resync over and skips the tables it finished.
- **What it could not write (D45).** Held rows and dead letters are counted apart from the rows
  the replicator changed later, and a table with either is an item; ``✓`` needs neither.
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Optional, TextIO

from .. import activity, systemd
from ..apply.applier import Applier, DlqThreshold, RetryPolicy
from ..apply.encoding import EncodePolicy
from ..config.model import ReplicatorConfig
from ..envfile import DEFAULT_ENV_FILE, ENV_FILE_ENV
from ..errors import ReplicatorError
from ..exit_codes import ExitCode
from ..mapping.derive import derive_mappings
from ..mapping.fingerprint import table_fingerprint
from ..mapping.model import MappingSet, TableMapping
from ..meta import init_record, lease, markers, operation, resync_run, run_mapping, schema, snapshot_progress
from ..meta.snapshot_progress import Progress
from ..runnable import HOST_CONFIG, Command, dfr, dlq_list_command, logs_command, shell_sql
from ..sentinel import STATE_DIR_ENV
from ..services import Services
from ..snapshot.snapshot import (
    PIECE_ROWS,
    SnapshotOptions,
    Snapshotter,
    TableResult,
    choose_tables,
    new_run_id,
    progress_fingerprint,
)
from ..source import dsql_rows
from ..source.dsql_catalog import collect_dsql_catalog
from ..supervisor.catalog_refresh import KNOWN_TABLES, exclude_at_init, init_exclusions, known_tables, target_schemas
from ..target import rows as target_rows
from ..target import triggers
from ..target.catalog import CatalogSnapshot, TableInfo, collect_target_catalog, load_catalog
from ..target.db import TargetDb
from ..target.pool import TargetPool, settings_for
from . import prompt, surface
from .output import (GO_ON_AGAIN, Check, after_ctrl_c, cells, count, format_duration, listed, next_block, prose_lines,
                     say_details, state_line, stop_rows, when)
from .prompt import QUESTION_MAX, confirm_question
from .report import Fact, Report, from_json, looks, print_report, render_json, render_text


@dataclass
class Session:
    cfg: ReplicatorConfig
    db: TargetDb                    # target, lenient loaders installed
    dsql: TargetDb
    dsql_catalog: CatalogSnapshot
    mappings: MappingSet
    policy: EncodePolicy

    def close(self) -> None:
        self.db.close()
        self.dsql.close()


def open_session(cfg: ReplicatorConfig, services: Services, *, writes: bool = False) -> Session:
    """``writes``: the command writes target rows, so triggers that would fire refuse it (20-15)."""
    db = services.open_target(cfg)
    dsql: Optional[TargetDb] = None
    try:
        schema.require_current(db)
        state = lease.read_state(db)
        db.rollback()
        if state.frozen_at is not None:
            raise lease.frozen_error(state)
        target_rows.install_loaders(db)
        dsql = services.open_dsql(cfg)
        dsql_rows.install_loaders(dsql)
        fresh = collect_dsql_catalog(dsql, cfg.source.cluster_id)
        cached = load_catalog(db, "dsql")
        db.rollback()
        known = known_tables(cached) if cached is not None else sorted(fresh.tables)
        dsql_catalog = replace(fresh, server={**fresh.server, KNOWN_TABLES: known})
        target = collect_target_catalog(db, target_schemas(cfg, dsql_catalog))
        excluded = init_exclusions(db)
        db.rollback()
        mappings = exclude_at_init(derive_mappings(dsql_catalog, target, cfg.mapping, cfg.target.engine,
                                                   known_source_tables=known), excluded)
        if writes:
            triggers.check_run(cfg.target.engine, mappings, target)
    except BaseException:
        db.close()
        if dsql is not None:
            dsql.close()
        raise
    return Session(cfg, db, dsql, dsql_catalog, mappings, EncodePolicy.of(cfg.policy))


def _table_list(session: Session, tables: Optional[str]) -> list[str]:
    if tables:
        return [t.strip() for t in tables.split(",") if t.strip()]
    return sorted(k for k, m in session.mappings.tables.items() if m.replicable)


# --------------------------------------------------------------------------- the words re-typed

DEFAULT_CHUNK_ROWS = 5000
SERVICE_USER = "dfr"
RESYNC_UNIT = systemd.RESYNC_UNIT
# Set in the background unit's environment: the resync it runs records the unit (D46).
UNIT_ENV = "DFR_RESYNC_UNIT"
MAPPING_WAIT_SECONDS = 120.0        # how long a resync waits for the replicator to take its mapping (D42)
MAPPING_POLL_SECONDS = 5.0
_RUNNING = ("active", "activating", "reloading", "deactivating")
# What the wrapper gives (deploy/dfr) that a child run as dfr must see too.
_PASSED_ON = (STATE_DIR_ENV, ENV_FILE_ENV, "DFR_WRAPPER")
_SIMPLE = re.compile(r"[a-z_][a-z0-9_]*")

# The screen's width (S27).
WIDTH = 76

SNAPSHOT_EFFECT = (
    "for each table it replaces the target's rows with DSQL's rows (every column, NULLs included), adds the "
    "rows only DSQL has and deletes the target rows DSQL does not have; a row the replicator changes after the "
    "snapshot read keeps its newer change. A value that is right on the target and wrong in DSQL (for example a "
    "column the migration left out, NULL in DSQL) is overwritten.")
# The preview's caveat, on the default screen: the question is the one point where the operator
# decides, and the overwrite was only behind --verbose (the 2026-12-07 output review, CRIT-05). No
# guide citation on a default screen (the 2026-12-18 skeleton): the guide's section is the full
# rendering's (OVERWRITES_GUIDE).
OVERWRITES = ("every column takes DSQL's value, NULLs included, and the target rows DSQL lacks are deleted: only "
              "when DSQL holds the right data")
OVERWRITES_GUIDE = "getting started, When verification reports differences"


def _what(tables: Sequence[str]) -> str:
    """``app.orders``, or ``2 tables``: what the question and the started line name."""
    return tables[0] if len(tables) == 1 else count(len(tables), "table")


def overwrite_question(tables: Sequence[str], *, background: bool) -> str:
    """``Type yes to overwrite app.orders on the target (Enter cancels)``: what yes does, not
    "start it" (CRIT-05), one line of at most ``QUESTION_MAX`` cells with its colon (conventions
    §4): a table name too long for it is counted instead (``1 table``). In the background or not,
    the same words: the started line and its next: say what follows."""
    question = confirm_question("yes", f"overwrite {_what(tables)} on the target")
    if cells(question) + 1 > QUESTION_MAX:
        question = confirm_question("yes", f"overwrite {count(len(tables), 'table')} on the target")
    return question


@dataclass(frozen=True)
class Words:
    """The options the operator gave, to print the same command again (D108): the preview's
    ``next:``, the resume item's ``--restart``, the background unit's command line."""

    tables: Optional[str]
    chunk_rows: int = DEFAULT_CHUNK_ROWS
    restart: bool = False

    def options(self, *, tables: Optional[str] = None, restart: Optional[bool] = None) -> list[str]:
        named = tables if tables is not None else self.tables
        again = self.restart if restart is None else restart
        return [*(["--tables", named] if named else ["--all"]),
                *(["--chunk-rows", str(self.chunk_rows)] if self.chunk_rows != DEFAULT_CHUNK_ROWS else []),
                *(["--restart"] if again else [])]

    def command(self, *, tables: Optional[str] = None, restart: Optional[bool] = None,
                chunk_rows: Optional[int] = None, yes: bool = False) -> Command:
        """The same resync again. A person's command (S4): it shows and asks; ``yes``: with
        ``--yes``, confirmed, for the question's ``next:`` without a terminal."""
        words = replace(self, chunk_rows=chunk_rows) if chunk_rows is not None else self
        command = dfr("admin", "resync", *words.options(tables=tables, restart=restart), *(["--yes"] if yes else []))
        return replace(command, confirmed=yes)


# --------------------------------------------------------------------------- the entry point


def run_snapshot(cfg: ReplicatorConfig, services: Services, *, tables: Optional[str], chunk_rows: int, restart: bool,
                 out: TextIO, yes: bool, as_json: bool = False,
                 clock: Callable[[], float] = time.monotonic, verbose: bool = False, foreground: bool = False,
                 stdin: TextIO = sys.stdin, environ: Optional[Mapping[str, str]] = None,
                 euid: Callable[[], int] = os.geteuid, runner: Callable[..., Any] = subprocess.run,
                 execvp: Callable[[str, list[str]], Any] = os.execvp, sleep: Callable[[float], None] = time.sleep,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                 config_path: Optional[str] = None, interactive: Optional[bool] = None,
                 color: bool = False) -> int:
    """``admin resync``: where it runs (D46), then the preview, the question and the resync. Before
    the clone (S15) ``cmd_resync`` refuses it first, before a background unit or a child as dfr.
    ``color``: the screens' labels, marks and commands painted (the review of 2026-12-08)."""
    environ = os.environ if environ is None else environ
    words = Words(tables, chunk_rows, restart)
    terminal = prompt.interactive(stdin, out, environ) if interactive is None else interactive
    root = euid() == 0
    if root and terminal and not foreground and not as_json:
        unit = systemd.read_unit(RESYNC_UNIT, run=runner)
        if unit is not None:
            return _in_background(words, unit, out=out, stdin=stdin, yes=yes, verbose=verbose, environ=environ,
                                  runner=runner, config=_config(config_path), color=color)
    if root:
        # A resync never runs as root: the same command again, as the service user.
        argv = _as_dfr(_config(config_path), words, environ=environ, yes=yes, verbose=verbose, as_json=as_json)
        out.flush()
        execvp(argv[0], argv)
        return ExitCode.RUNTIME_ERROR       # only when execvp returned (a test's)
    return _here(cfg, services, words, out=out, stdin=stdin, yes=yes, as_json=as_json, verbose=verbose,
                 terminal=terminal, clock=clock, environ=environ, runner=runner, sleep=sleep, now=now,
                 color=color and not as_json)


def _config(given: Optional[str]) -> str:
    """The configuration file this command loaded, for a child that runs the same command."""
    if given:
        return os.path.abspath(given)
    from ..config import last_loaded

    loaded = last_loaded()
    return os.path.abspath(str(loaded.path)) if loaded is not None else HOST_CONFIG


def _program() -> list[str]:
    from .service_cmd import _program as program

    return program()


def _passed_on(environ: Mapping[str, str]) -> list[str]:
    return [f"{name}={environ[name]}" for name in _PASSED_ON if environ.get(name)]


def preview_argv(config: str, words: Words, *, environ: Mapping[str, str]) -> list[str]:
    """``runuser -u dfr -- env DFR_STATE_DIR=… DFR_ENV_FILE=… DFR_ACTIVITY=off DFR_NO_PROMPT=1 <bin>
    <config> admin resync … --json``: the preview as the service user, with no activity line and
    no question (D46)."""
    return ["runuser", "-u", SERVICE_USER, "--", "env", *_passed_on(environ), f"{activity.OFF_ENV}=off",
            f"{prompt.NO_PROMPT_ENV}=1", f"{activity.BY_ENV}={activity.who(environ)}", *_program(), config,
            "admin", "resync", *words.options(), "--json"]


def unit_argv(config: str, words: Words, *, verbose: bool) -> list[str]:
    """What the background unit runs: the resync, confirmed, in its own process (D46)."""
    return [*_program(), config, "admin", "resync", *words.options(), *(["--verbose"] if verbose else []),
            "--yes", "--foreground"]


def _as_dfr(config: str, words: Words, *, environ: Mapping[str, str], yes: bool, verbose: bool,
            as_json: bool) -> list[str]:
    """The same command as the service user (``runuser``), in this terminal or none."""
    return ["runuser", "-u", SERVICE_USER, "--", "env", *_passed_on(environ),
            f"{activity.BY_ENV}={activity.who(environ)}", *_program(), config, "admin", "resync", *words.options(),
            *(["--yes"] if yes else []), *(["--verbose"] if verbose else []), *(["--json"] if as_json else []),
            "--foreground"]


# --------------------------------------------------------------------------- in the background (D46)


def _previewed() -> int:
    """The resync's exit without a terminal and without --yes (or with --json): 2, nothing changed
    (the benchmark review of 2026-12-09, rank 10; it was 0, S5)."""
    return surface.find(("admin", "resync")).previewed_exit


def _running_refusal(what: str) -> ReplicatorError:
    return ReplicatorError(what, why="one resync runs at a time",
                           action="follow it; start another one once it has finished", commands=(dfr("status"),))


# The next: of a resync started in the background: status --wait ends by itself once every table
# is compared (D13 of batch B; the 2026-12-18 redesign's goal, G07, in status's words: WAIT_LABEL).
RESYNC_WAIT_NOTE = "wait until every table is compared"


def _hold(db: TargetDb, *, by: str, now: datetime) -> operation.Holder:
    """The resync lock and its row (D4, D5), before the preview and the question: a resync whose
    lock another session holds is refused as ``_refuse_if_running`` refuses one, with who runs it;
    then a rollback or a teardown in progress refuses it (``_refuse_others``). The activity log
    gets its ``started`` line (rank 2 (3))."""
    holder = operation.begin(db, "resync", command=activity.command_text(activity.words), by=by,
                             phase="at its question", now=now)
    if holder is None:
        other = operation.held_by(db, "resync") or operation.InProgress("resync", written=False)
        raise _running_refusal(_held_text(other, now))
    try:
        _refuse_others(db)
    except BaseException:
        holder.end()
        raise
    activity.started()
    return holder


def _held_text(other: operation.InProgress, now: datetime) -> str:
    """``a resync is running already (started 10:04 UTC by bob, reloading, pid 4242 on
    ip-10-0-1-5)``: the resync whose lock another session holds, as ``_refuse_if_running`` names
    one, and where its process is."""
    if not other.written:
        return "a resync is running already (its details are not written yet)"
    parts = [f"started {_at(other.since, now)}" + (f" by {other.by}" if other.by else "")] if other.since else []
    parts += [part for part in (other.phase, operation.where(other)) if part]
    return "a resync is running already" + (f" ({', '.join(parts)})" if parts else "")


def _refuse_others(db: TargetDb) -> None:
    """A rollback or a teardown in progress refuses a resync (D4): at its start, and again right
    before it records its run and reloads the first row (``_resync``). Reads only."""
    found = operation.read(db)
    for kind in ("rollback", "teardown"):
        other = operation.held_by(db, kind, found=found)
        if other is not None:
            raise operation.refusal("resync", other, why=operation.WHY[("resync", kind)])


def _in_background(words: Words, unit: systemd.UnitState, *, out: TextIO, stdin: TextIO, yes: bool, verbose: bool,
                   environ: Mapping[str, str], runner: Callable[..., Any], config: str, color: bool = False) -> int:
    if unit.active in _RUNNING:
        raise _running_refusal(f"a resync is running already in the background ({RESYNC_UNIT})")
    # The preview, as dfr: its own checks (the replicator's mapping, a resync of its own running)
    # refuse here, before the question; their lines go to the terminal (standard error), its report
    # comes back.
    done = runner(preview_argv(config, words, environ=environ), stdout=subprocess.PIPE, text=True, check=False)
    try:
        document = json.loads(done.stdout or "")
    except ValueError:
        document = None
    # The child's preview exits as any preview without a terminal does (2, nothing changed): that
    # is its report, as an exit 0 was before the benchmark review of 2026-12-09 (rank 10).
    previewed = isinstance(document, dict) and "error" not in document and (
        done.returncode == 0 or (done.returncode == _previewed() and bool((document.get("data") or {}).get("dry_run"))))
    if not previewed:
        if isinstance(document, dict) and "error" not in document:
            print_report(from_json(document), out, verbose=verbose, color=color)
        if done.returncode == 0:
            # Nothing to show and nothing refused: say so, rather than end without a word.
            raise ReplicatorError("the resync's preview gave no report: nothing was started",
                                  why=f"the preview, run as {SERVICE_USER}, ended without its report",
                                  action="see its error in the log", commands=(logs_command(errors=True),))
        return int(done.returncode)         # the child printed its error, or its screen is shown
    report = replace(from_json(document), exit_code=0)      # a plan before the question, not a refusal
    tables = report.data.get("tables") or []
    ask = prompt.Ask("yes", overwrite_question(tables, background=True), (words.command(yes=True),),
                     again=(words.command(),))
    outcome = prompt.preview_then_ask(report, ask, yes=yes, out=out, stdin=stdin, verbose=verbose, interactive=True,
                                      color=color)
    if outcome != "go":
        activity.note("declined at the prompt")
        return ExitCode.OK
    environment = {name: environ[name] for name in (STATE_DIR_ENV,) if environ.get(name)}
    environment.update({activity.BY_ENV: activity.who(environ), prompt.NO_PROMPT_ENV: "1", UNIT_ENV: RESYNC_UNIT})
    state = systemd.start_transient(RESYNC_UNIT, unit_argv(config, words, verbose=verbose),
                                    env_file=environ.get(ENV_FILE_ENV) or DEFAULT_ENV_FILE,
                                    environment=environment, run=runner)
    if state is not None and state.load == "not-found":
        # --collect removes a unit that ended at once; one that did not start reads the same.
        raise ReplicatorError(
            "the background resync is not running: it ended already, or it did not start",
            why="systemd has no unit of that name now", action="see which: its result, then its log",
            commands=(dfr("status", "--verbose"), logs_command(errors=True)))
    if state is None or state.active not in ("active", "activating"):
        raise ReplicatorError(
            "the background resync did not start",
            why=systemd.describe(state, datetime.now(timezone.utc)) if state is not None
            else "systemd-run could not run", action="see why in the log", commands=(logs_command(errors=True),))
    # What is happening, in words, as line 1 (a lead: the 2026-12-18 redesign); the unit's name,
    # which nothing here asks for, in the record and with --verbose.
    are = "is" if len(tables) == 1 else "are"
    out.write(state_line("running", [f"{_what(tables)} {are} reloading from DSQL in the background",
                                     f"{count(len(tables), 'table')} {are} reloading from DSQL in the background"],
                         color=color) + "\n")
    unit_line = f"  unit  {RESYNC_UNIT}\n"
    activity.show(out, unit_line if verbose else "", full=unit_line)
    # It ends by itself once every table is verified (D13 of batch B; status --wait's limit, 24h).
    out.write("\n".join(_next_lines(RESYNC_WAIT_NOTE, (dfr("status", "--wait"),), color=color)) + "\n")
    activity.note(f"started in the background ({RESYNC_UNIT})")
    return ExitCode.OK


# --------------------------------------------------------------------------- in this process


@dataclass
class TablePlan:
    info: TableInfo
    mapping: TableMapping
    progress: Optional[Progress]           # the table's row as found
    resume: bool = False                   # go on from that row (D43)
    skip: bool = False                     # finished by the interrupted resync this one takes over (A9)
    blockers: list[str] = field(default_factory=list)
    dsql_count: int = 0
    target_count: int = 0
    composite: Optional[Check] = None      # A8's advice

    @property
    def key(self) -> str:
        return self.info.key


@dataclass
class Plan:
    tables: list[TablePlan]
    run_id: str
    adopted: bool                          # an interrupted resync's run id, taken over
    live: bool                             # a replicator holds a live lease
    by: str

    @property
    def work(self) -> list[TablePlan]:
        return [t for t in self.tables if not t.skip]

    @property
    def estimates(self) -> dict[str, int]:
        return {t.key: t.dsql_count for t in self.work}


def _at(moment: datetime, now: Optional[datetime] = None) -> str:
    """A start time as every screen gives it (STYLE rule 4): the time today, else with its date."""
    return when(moment, now or datetime.now(timezone.utc), ago=False)


def plan_tables(session: Session, chosen: Sequence[tuple[TableInfo, TableMapping]], *, restart: bool, now: datetime,
                by: str, chunk_rows: int = DEFAULT_CHUNK_ROWS, count: bool = True) -> Plan:
    """What the resync does with each chosen table (D43, A8, A9), read before anything is written."""
    db = session.db
    state = lease.read_state(db)
    db.rollback()
    reset = init_record.reset_at(db)
    back = markers.return_to_dsql(db)
    rows = {info.key: snapshot_progress.load(db, info.key) for info, _ in chosen}
    db.rollback()

    def blockers(row: Progress, info: TableInfo, mapping: TableMapping) -> list[str]:
        return snapshot_progress.resume_blockers(row, fingerprint=progress_fingerprint(info, mapping), reset_at=reset,
                                                 frozen_at=state.frozen_at,
                                                 unfrozen_at=back.unfrozen_at if back is not None else None, now=now)

    plans = []
    for info, mapping in chosen:
        row = rows[info.key]
        plan = TablePlan(info, mapping, row)
        if row is not None and not row.finished and not restart:
            plan.blockers = blockers(row, info, mapping)
            plan.resume = not plan.blockers
        plans.append(plan)
    run_id, adopted = new_run_id(), False
    ids = {p.progress.run_id for p in plans if p.progress is not None}
    if (not restart and len(ids) == 1 and None not in ids and all(p.progress is not None for p in plans)
            and any(not p.progress.finished for p in plans if p.progress is not None)):
        run_id, adopted = str(ids.pop()), True
        for p in plans:
            if p.progress is not None and p.progress.finished and not blockers(p.progress, p.info, p.mapping):
                p.skip = True
    if count:
        for p in plans:
            if p.skip:
                continue
            p.dsql_count = dsql_rows.count_rows(session.dsql, p.info)
            p.target_count = target_rows.count(db, p.mapping)
            db.rollback()
            p.composite = composite_check(session, p.info, p.mapping, target_count=p.target_count,
                                          chunk_rows=chunk_rows)
    return Plan(plans, run_id, adopted, state.held, by)


def composite_check(session: Session, info: TableInfo, mapping: TableMapping, *, target_count: int,
                    chunk_rows: int) -> Optional[Check]:
    """A8: a table whose target key is not the start of its DSQL key, with no DSQL index that
    starts with the target key's columns: the delete phase reads the whole DSQL table for each
    chunk of target keys. One ordered scan instead is later work; P1 names the optional index."""
    target_key = [c.source_name for c in mapping.pk_columns]
    width = len(target_key)
    if target_count == 0 or set(info.pk[:width]) == set(target_key):
        return None                         # an empty target: the delete phase reads nothing
    leads = [tuple(u.columns) for u in info.unique if u.columns and not u.partial]
    found = dsql_rows.index_leads(session.dsql, info)
    leads += found or []
    if any(len(lead) >= width and set(lead[:width]) == set(target_key) for lead in leads):
        return None
    reads = max(1, math.ceil(target_count / max(1, chunk_rows)))
    detail = (f"its DSQL key starts with {info.pk[0]}, so the delete phase reads the whole DSQL table for each "
              f"{count(chunk_rows, 'target key')} (about {count(reads, 'read')})")
    names = [info.schema, info.name, *target_key]
    if not all(_SIMPLE.fullmatch(name) for name in names):
        return Check("warn", info.key, detail, "an index on the target's key avoids that (optional)")
    index = f"dfr_{info.name}_{'_'.join(target_key)}"[:63]
    statement = f"CREATE INDEX ASYNC {index} ON {info.schema}.{info.name} ({', '.join(target_key)})"
    return Check("warn", info.key, detail, "an index on the target's key avoids that (optional)",
                 (shell_sql(statement, on="dsql", write=True),))


def _size(rows: int) -> str:
    if rows >= 1_000_000:
        return f"{rows / 1_000_000:.1f} M"
    return f"{rows:,}"


def preview_report(plan: Plan, words: Words, *, config: str) -> Report:
    """What the resync would do (D14, D34): the verdict, the tables that need a look (a resume, a
    start over, A8), and with --verbose each table's counts."""
    work = plan.work
    total = sum(t.dsql_count for t in work)
    if len(work) == 1:
        what, rows = work[0].key, f"about {count(total, 'row')}"
    else:
        what, rows = f"{len(work)} tables", f"about {_size(total)} {'row' if total == 1 else 'rows'}"
    skipped = len(plan.tables) - len(work)
    if skipped:
        rows += f"; {skipped} more done by the interrupted resync"
    # The replicator applies the changes, never replication (the run words of 2026-12-24, D9).
    tail = ("replication keeps running" if plan.live
            else "replication is not running: the replicator applies the changes made meanwhile when it starts")
    checks: list[Check] = [Check("warn", "overwrites", OVERWRITES)]
    for t in plan.tables:
        row = t.progress
        if t.skip:
            checks.append(Check("info", t.key, "done in the interrupted resync", verbose=True))
            continue
        if row is not None and not row.finished:
            if t.resume:
                where = f"after key {', '.join(str(v) for v in row.cursor)}" if (
                    row.phase == snapshot_progress.UPSERT and isinstance(row.cursor, list) and row.cursor) \
                    else f"in its {row.phase} phase"
                who = f" by {row.by}" if row.by else ""
                checks.append(Check("warn", t.key, f"an interrupted resync (started {_at(row.started_at)}{who}, "
                                    f"{row.phase} phase) is resumed {where}",
                                    "to reload it from the start instead",
                                    (words.command(tables=t.key, restart=True),)))
            elif t.blockers:
                checks.append(Check("warn", t.key, f"an interrupted resync ({_at(row.started_at)}, {row.phase} phase) "
                                    f"is not resumed: {'; '.join(t.blockers)}; {t.key} is reloaded from the start"))
            else:
                checks.append(Check("info", t.key, "an interrupted resync is reloaded from the start (--restart)",
                                    verbose=True))
        if t.composite is not None:
            checks.append(t.composite)
        checks.append(Check("info", t.key, f"DSQL {count(t.dsql_count, 'row')} · target "
                            f"{count(t.target_count, 'row')}", verbose=True))
    facts = [Fact("what it does", SNAPSHOT_EFFECT), Fact("guide", OVERWRITES_GUIDE),
             Fact("reads", f"{count(words.chunk_rows, 'DSQL row')} at a time, written "
                           f"{min(PIECE_ROWS, words.chunk_rows):,} per target transaction"),
             Fact("resync", plan.run_id + (" (the interrupted one, taken over)" if plan.adopted else ""))]
    data = {"dry_run": True, "run_id": plan.run_id, "adopted": plan.adopted, "live_run": plan.live,
            "tables": [t.key for t in work], "skipped": [t.key for t in plan.tables if t.skip],
            "estimates": plan.estimates, "resume": {t.key: t.resume for t in work},
            "target_rows": {t.key: t.target_count for t in work}}
    return Report(command="admin resync", config=config, checks=checks, facts=facts,
                  verdict=f"resync would replace {what} with DSQL's rows ({rows}); {tail}",
                  next_note=f"overwrite {_what([t.key for t in work])} on the target, confirmed",
                  next=(words.command(yes=True),), data=data,
                  more_command=dfr("admin", "resync", *words.options(), "--verbose"))


def _here(cfg: ReplicatorConfig, services: Services, words: Words, *, out: TextIO, stdin: TextIO, yes: bool,
          as_json: bool, verbose: bool, terminal: bool, clock: Callable[[], float], environ: Mapping[str, str],
          runner: Callable[..., Any], sleep: Callable[[float], None], now: Callable[[], datetime],
          color: bool = False) -> int:
    """The resync in this process: the checks, the preview and the question, the tables."""
    config = _config_label(cfg)
    by = activity.who(environ)
    notice = sys.stderr if as_json else out
    session = open_session(cfg, services, writes=True)
    holder: Optional[operation.Holder] = None
    try:
        # D5: the resync that may write holds its lock from here, before its preview and its
        # question; a preview only (--json, or no terminal, without --yes) reads, and refuses too.
        if yes or terminal and not as_json:
            holder = _hold(session.db, by=by, now=now())
        else:
            _refuse_others(session.db)
        keys = _table_list(session, words.tables)
        chosen = choose_tables(session.dsql_catalog, session.mappings, keys)
        unit = systemd.read_unit(RESYNC_UNIT, run=runner)
        in_unit = environ.get(UNIT_ENV) == RESYNC_UNIT
        # Inside the background unit, the unit is this process: an earlier resync recorded with it
        # is not running (killed, it left no end), and a foreground one is judged by its rows.
        _refuse_if_running(session.db, now=now(),
                           unit_active=False if in_unit else None if unit is None else unit.active in _RUNNING,
                           own_session=holder.session if holder is not None else None)
        await_run_mapping(session, [m for _, m in chosen], words, out=notice, clock=clock, sleep=sleep, by=by)
        plan = plan_tables(session, chosen, restart=words.restart, now=now(), by=by, chunk_rows=words.chunk_rows)
        preview = preview_report(plan, words, config=config)
        if not yes:
            if as_json:
                # Never asked: the preview, nothing changed, exit 2 (the background flow's child
                # reads it as its report, _in_background).
                document = render_json(replace(preview, exit_code=_previewed()))
                out.write(json.dumps(document, indent=2, default=str) + "\n")
                return _previewed()
            ask = prompt.Ask("yes", overwrite_question([t.key for t in plan.work], background=False),
                             (words.command(yes=True),), again=(words.command(),))
            outcome = prompt.preview_then_ask(preview, ask, yes=False, out=out, stdin=stdin, verbose=verbose,
                                              interactive=terminal, color=color)
            if outcome == "previewed":
                return _previewed()
            if outcome != "go":
                activity.note("declined at the prompt")
                return ExitCode.OK
        # The result under a preview that showed a ! item (its "overwrites", always) takes the look
        # hue for its ok word (V2-02); --yes and --json show none.
        looked = not yes and not as_json and terminal and looks(preview, verbose=verbose)
        return _resync(session, services, plan, words, out=out, as_json=as_json, verbose=verbose, terminal=terminal,
                       clock=clock, sleep=sleep, by=by, config=config,
                       unit=RESYNC_UNIT if in_unit else None, color=color, look=looked, holder=holder)
    finally:
        if holder is not None:
            holder.end()
        session.close()


def _config_label(cfg: ReplicatorConfig) -> str:
    from ..config import last_loaded

    loaded = last_loaded()
    return str(loaded.path) if loaded is not None and loaded.config is cfg else ""


def _refuse_if_running(db: TargetDb, *, now: datetime, unit_active: Optional[bool],
                       own_session: Optional[int] = None) -> None:
    """``own_session``: this resync's, which holds the resync lock already: a run recorded with
    that session is not another one running (D3)."""
    found = resync_run.state(db, now=now, unit_active=unit_active, own_session=own_session)
    db.rollback()
    if found.running and found.run is not None:
        who = f" by {found.run.by}" if found.run.by else ""
        raise _running_refusal(f"a resync is running already (started {_at(found.run.started_at)}{who})")


# --------------------------------------------------------------------------- the replicator's mapping (D42)


def _differing(db: TargetDb, mine: Mapping[str, str], owner: Optional[str]) -> list[str]:
    published = run_mapping.published(db)
    db.rollback()
    if published is None or published.owner != owner:
        return sorted(mine)                 # not published yet by the replicator that holds the lease
    return sorted(k for k, fp in mine.items() if published.fingerprints.get(k) != fp)


def await_run_mapping(session: Session, mappings: Sequence[TableMapping], words: Words, *, out: TextIO,
                      clock: Callable[[], float], sleep: Callable[[float], None], by: str,
                      wait_seconds: float = MAPPING_WAIT_SECONDS, poll_seconds: float = MAPPING_POLL_SECONDS) -> None:
    """Refuse unless the replicator applies the changes after the reload with the mapping the
    resync writes the tables with (D42, A1). While a replicator holds the lease: compare the
    fingerprints it published, ask it to refresh when they differ, and wait. Without one: compare
    with the mapping replication would start with (the cached DSQL catalog and the live target)."""
    db = session.db
    mine = {m.source_key: table_fingerprint(m) for m in mappings}
    if not mine:
        return
    state = lease.read_state(db)
    db.rollback()
    if not state.held:
        _check_start_mapping(session, mine, words)
        return
    differ = _differing(db, mine, state.owner_id)
    if not differ:
        return
    asked = run_mapping.request_refresh(db, by=by)
    names = ", ".join(differ)
    waiting = (f"waiting for the replicator to take the new mapping of {names} (asked at "
               f"{when(asked, asked, ago=False)})")
    out.write("\n".join(prose_lines(waiting, indent=0, hang=0, width=WIDTH)) + "\n")
    out.flush()
    deadline = clock() + wait_seconds
    while clock() < deadline:
        sleep(poll_seconds)
        state = lease.read_state(db)
        db.rollback()
        if not state.held:
            _check_start_mapping(session, mine, words)
            return
        differ = _differing(db, mine, state.owner_id)
        if not differ:
            return
    names = ", ".join(differ)
    raise ReplicatorError(
        f"the replicator still replicates {names} with an older mapping",
        why="changes made after the reload would be dropped or written without the new columns",
        # Nothing in the configuration changed, so the start alone would leave replication that is
        # on as it is (S8): a restart with nothing changed is a stop, then a start.
        action="restart replication (the replicator derives the mapping at its start), then resync again",
        commands=(dfr("stop"), dfr("start"), words.command(tables=",".join(differ))))


def _check_start_mapping(session: Session, mine: Mapping[str, str], words: Words) -> None:
    from ..apply.replication import catalog_state

    db = session.db
    found, _ = catalog_state(session.cfg, db, check_triggers=False, check_infeasible=False)
    db.rollback()
    if found is None:
        return                              # replication cannot start without init: its start says so
    differ = sorted(k for k, fp in mine.items()
                    if (m := found.mappings.tables.get(k)) is None or not m.replicable or table_fingerprint(m) != fp)
    if differ:
        names = ", ".join(differ)
        raise ReplicatorError(
            f"replication would start with an older mapping of {names}",
            why="the replicator derives its mapping from the DSQL catalog init stored, which is older than DSQL's: "
                "changes made after the reload would be dropped or written without the new columns",
            action="store DSQL's catalog, then resync again",
            commands=(dfr("admin", "mapping", "refresh"), words.command(tables=",".join(differ))))


# --------------------------------------------------------------------------- the resync


def _resync(session: Session, services: Services, plan: Plan, words: Words, *, out: TextIO, as_json: bool,
            verbose: bool, terminal: bool, clock: Callable[[], float], sleep: Callable[[float], None], by: str,
            config: str, unit: Optional[str], color: bool = False, look: bool = False,
            holder: Optional[operation.Holder] = None) -> int:
    cfg = session.cfg
    db = session.db
    # Right before the run is recorded and the first row reloaded (D4): a rollback that began
    # during the question refuses it now; nothing was written yet.
    _refuse_others(db)
    if holder is not None:
        holder.phase("reloading")
    pool = TargetPool(lambda: services.open_target(cfg), settings_for(cfg.target.engine, cfg.policy.zero_date), size=2)
    reader: Optional[TargetDb] = None
    results: list[TableResult] = []
    run = resync_run.begin(db, run_id=plan.run_id, by=plan.by, tables=[t.key for t in plan.tables],
                           estimates=plan.estimates, unit=unit,
                           session=holder.session if holder is not None else None)
    ended = False

    def end(result: str) -> None:
        nonlocal ended
        if ended:
            return
        ended = True
        try:
            db.rollback()
            resync_run.end(db, run.run_id, result=result)
        except Exception:  # noqa: BLE001 - the record is status's; the resync's own error wins
            pass

    try:
        applier = Applier(pool, None, lambda: session.mappings,
                          retry=RetryPolicy(cfg.retry.base_seconds, cfg.retry.cap_seconds, cfg.retry.max_retries),
                          dlq_threshold=DlqThreshold(cfg.policy.dlq_threshold.count, cfg.policy.dlq_threshold.ratio_1h),
                          hold_timeout_seconds=cfg.policy.hold_timeout_seconds,
                          kill_point=services.kill_point)
        reader = services.open_target(cfg)
        target_rows.install_loaders(reader)
        last = [clock()]

        def progress(result: TableResult, phase: str) -> None:
            if (terminal or verbose) and not as_json and clock() - last[0] >= 5:
                last[0] = clock()
                out.write(f"  {result.table}: {phase} phase · {count(result.upserted, 'row')} copied · "
                          f"{result.deleted:,} deleted\n")
                out.flush()

        snapshotter = Snapshotter(dsql=session.dsql, reader=reader, applier=applier,
                                  dsql_catalog=session.dsql_catalog, mappings=session.mappings,
                                  engine=cfg.target.engine, policy=session.policy, progress_db=db,
                                  options=SnapshotOptions(chunk_rows=words.chunk_rows, restart=words.restart,
                                                          progress=progress, sleep=sleep))
        for t in plan.work:
            await_run_mapping(session, [t.mapping], words, out=sys.stderr if as_json else out, clock=clock,
                              sleep=sleep, by=by)
            results.append(_one_table(snapshotter, t, plan, words))
    except lease.FrozenError:
        end("stopped: replication frozen by rollback")
        raise
    except KeyboardInterrupt:
        end("stopped: interrupted")
        if not as_json:
            # The stop's screen (conventions §6): line 1 how far it got, what is done and what is
            # left by name, the command that goes on from there, then where the details are.
            after_ctrl_c(out)
            finished = {r.table for r in results} | {t.key for t in plan.tables if t.skip}
            done = [t.key for t in plan.tables if t.key in finished]
            to_do = [t.key for t in plan.tables if t.key not in finished]
            again = words.command(restart=False)        # --restart again would start over
            lines = [state_line("stopped (Ctrl-C)", f"{len(done)} of {count(len(plan.tables), 'table')} reloaded",
                                color=color),
                     *stop_rows(listed(done, 5) if done else None, listed(to_do, 5) if to_do else None),
                     "", *next_block(GO_ON_AGAIN, again, color=color)]
            out.write("\n".join(lines) + "\n")
            say_details(out, color=color)
            prompt.tell_own_stop()
        return ExitCode.INTERRUPTED
    except ReplicatorError as exc:
        end(f"stopped: {exc.what}")
        raise
    except BaseException as exc:
        end(f"stopped: {type(exc).__name__} (see the log)")
        raise
    finally:
        if reader is not None:
            reader.close()
        pool.close()
    end("done")
    skipped = [t.key for t in plan.tables if t.skip]
    complete = all(r.complete for r in results)
    if words.tables is None and complete:
        markers.record_rebaselined(db, by=plan.by, tables=len(plan.tables))
    report = resync_report(results, every=words.tables is None, skipped=skipped, config=config)
    if as_json:
        document = render_json(report)
        document["tables"] = [r.__dict__ for r in results]
        out.write(json.dumps(document, indent=2, default=str) + "\n")
    else:
        print_report(report, out, verbose=verbose, color=color, title=bool(config), look=look)
    return ExitCode.OK


def _one_table(snapshotter: Snapshotter, t: TablePlan, plan: Plan, words: Words) -> TableResult:
    try:
        return snapshotter.table(t.info, t.mapping, run_id=plan.run_id, by=plan.by, resume=t.resume)
    except target_rows.KeyRoundTripError as exc:
        raise ReplicatorError(
            f"{t.key}: rows were copied, but rows DSQL no longer has cannot be removed",
            why=f"{exc.what}: its target key type does not map back to one DSQL key",
            action="compare the two sides, then remove the extra rows by hand",
            commands=(dfr("verify", "--tables", t.key),)) from None
    except dsql_rows.DsqlReadError as exc:
        if exc.limit:
            smaller = max(100, words.chunk_rows // 5)
            raise dsql_rows.DsqlReadError(
                exc.what, why=f"{exc.why}\nDSQL ended the read at a transaction limit or a timeout",
                action="read fewer rows at a time; it goes on where it stopped",
                commands=(words.command(tables=t.key, chunk_rows=smaller, restart=False),)) from None
        if t.resume:
            raise dsql_rows.DsqlReadError(
                exc.what, why=exc.why,
                action="the read went on from an interrupted resync: reload the table from the start instead",
                commands=(words.command(tables=t.key, restart=True),)) from None
        raise


# --------------------------------------------------------------------------- the end screen


def table_text(r: TableResult) -> str:
    """``573 rows copied · 2 deleted · 3 kept (the replicator changed them later) · 3s``: what
    changed on the target, the rows the replicator had changed later (kept, newer) only when there
    are some."""
    parts = [f"{count(r.written, 'row')} copied", f"{r.deleted:,} deleted"]
    if r.kept:
        parts.append(f"{r.kept:,} kept (the replicator changed them later)")
    return " · ".join(parts) + f" · {format_duration(r.seconds)}" + (" (resumed)" if r.resumed else "")


def resync_line(r: TableResult) -> str:
    """``  app.orders  573 rows copied · 2 deleted · 3s``, with the held rows and dead letters,
    which are never folded into kept (D45)."""
    return f"  {r.table}  {table_text(r)}" + "".join(f" · {part}" for part in _missing(r))


def _missing(r: TableResult) -> list[str]:
    parts = []
    if r.held:
        parts.append(f"{r.held:,} row{'s' if r.held != 1 else ''} held")
    letters = r.dead_letters + r.delete_dead_letters
    if letters:
        parts.append(f"{letters:,} dead letter{'s' if letters != 1 else ''}")
    return parts


def _incomplete(r: TableResult) -> Check:
    parts = []
    if r.held:
        parts.append(f"{r.held:,} row{'s' if r.held != 1 else ''} held (a UNIQUE value is still taken on the target; "
                     "the replicator retries them)")
    letters = r.dead_letters + r.delete_dead_letters
    if letters:
        parts.append(f"{letters:,} dead letter{'s' if letters != 1 else ''}")
    commands: tuple[Command, ...] = ()
    if r.held and letters:
        note = f"see them, fix the cause, then replay the dead letter{'s' if letters != 1 else ''}"
        commands = (dfr("status", "--verbose"), dlq_list_command())
    elif letters:
        note = f"see them and fix the cause, then replay the dead letter{'s' if letters != 1 else ''}"
        commands = (dlq_list_command(),)
    else:
        note = "see them; the replicator writes them once the value is free"
        commands = (dfr("status", "--verbose"),)
    # The default screen (the 2026-12-18 skeleton): one row, and next: the first step of the
    # first such table, one command; the full rendering keeps the remedy as it was.
    return Check("warn", r.table, " · ".join(parts) + "\n" + table_text(r), note, commands, "resync_incomplete",
                 short=f"{r.table}: " + " · ".join(_missing(r)),
                 step=("see them", commands[:1]))


def resync_report(results: Sequence[TableResult], *, every: bool, skipped: Sequence[str] = (),
                  config: str = "") -> Report:
    """The end of a resync (D34, D45): the verdict, the tables with rows not on the target yet,
    each with what to do; with --verbose every table's counts."""
    equal = [r for r in results if r.complete]
    missing = [r for r in results if not r.complete]
    checks: list[Check] = []
    for r in results:
        checks.append(Check("ok", r.table, table_text(r)) if r.complete else _incomplete(r))
    checks += [Check("info", key, "done in the interrupted resync", verbose=True) for key in skipped]
    parts = []
    same = len(equal) + len(skipped)
    if same:
        parts.append(f"{same} table{'s' if same != 1 else ''} equal{'s' if same == 1 else ''} DSQL as of "
                     f"{'its' if same == 1 else 'their'} read")
    if missing:
        parts.append(f"{len(missing)} table{'s' if len(missing) != 1 else ''} "
                     f"{'has' if len(missing) == 1 else 'have'} rows not on the target yet")
    # Line 1 one line (conventions §1): the counts alone when both clauses do not fit.
    total = len(results) + len(skipped)
    short = (f"{len(missing)} of {count(total, 'table')} {'has' if len(missing) == 1 else 'have'} rows not on the "
             "target yet" if missing else "; ".join(parts))
    report = Report(command="admin resync", config=config, checks=checks, verdict="resync done: " + "; ".join(parts),
                    state=state_line("done", ["; ".join(parts), short], record=False),
                    facts=[Fact("meanwhile", "the replicator applies the changes made after each table's read")],
                    data={"tables_done": [r.table for r in results], "skipped": list(skipped)},
                    verbose_option=False)
    if not missing:
        names = [r.table for r in results] + list(skipped)
        report.next_note = "check it" if len(names) == 1 else "check them"
        report.next = (dfr("verify") if every else dfr("verify", "--tables", ",".join(names)),)
    return report


def resync_summary(results: list[TableResult], *, every: bool, verbose: bool = False) -> list[str]:
    """The end screen's lines (``resync_report`` rendered)."""
    return render_text(resync_report(results, every=every), verbose=verbose, title=False).splitlines()


def _next_lines(note: str, commands: Sequence[Command], *, color: bool = False) -> list[str]:
    """A ``next:`` after a line of the screen: a blank line before it (the review of 2026-12-08)."""
    from .report import command_lines

    return ["", *command_lines(note, commands, here="host", label="next:", label_indent=0, color=color)]
