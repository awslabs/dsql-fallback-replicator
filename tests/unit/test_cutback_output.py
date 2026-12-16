# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``rollback``'s screens without a database: the default and the ``--verbose`` screen of each
outcome (D34), what is printed once, and that nothing of the JSON report is left out.

``run_cutback`` runs for real; only what it reads from ``_dfr_meta``, the catalogs and the
target is replaced, so the checks, the trust report, the plan and the actions are the ones a
real run prints. The scenarios hold what used to be printed twice: several checks with one
remedy (global settings, triggers, FKs of one table, records that arrived before the freeze),
a table that differed and never matched, triggers whose DEFINER changed.
"""

from __future__ import annotations

import dataclasses
import io
import itertools
import json
import re
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import cutback_cmd, status_cmd
from dsql_fallback_replicator.cli.cutback_cmd import CutbackOptions, run_cutback
from dsql_fallback_replicator.cli.output import is_copy_marker, plain
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping
from dsql_fallback_replicator.meta import cutback_log, snapshot_progress
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.meta.resync_run import ResyncRun, ResyncState
from dsql_fallback_replicator.meta.snapshot_progress import Progress
from dsql_fallback_replicator.meta.verify_log import Entry
from dsql_fallback_replicator.runnable import wrap_command
from dsql_fallback_replicator.supervisor.canary import Live
from dsql_fallback_replicator.supervisor.catalog_refresh import CatalogState, counts, enforce_infeasible_policy
from dsql_fallback_replicator.target import identity
from dsql_fallback_replicator.target.integrity import OrphanScan, TriggerCheck
from dsql_fallback_replicator.target.sequences import Generator
from dsql_fallback_replicator.target.triggers import RestoreAction, SavedTrigger

from .catalog_builders import snapshot
from .runnable_checks import problems as command_problems
from .runnable_checks import rendered_problems

# rollback's clock (cutback_cmd._now, set by install) and the status report's ``now``: both are
# this moment, taken once at import. rollback read the real clock before: a run that imported
# before 00:00 UTC and ran a test after printed its records dated, and at() did not. So two tests
# of test_rollback_reloads failed in the full run of 2026-12-07 and passed alone (they fail so
# with the clock moved from 23:55 to 00:10 UTC between collection and run).
NOW = datetime.now(timezone.utc).replace(microsecond=0)
FROZEN_AT = NOW - timedelta(minutes=5)
MYSQL, POSTGRESQL = "aurora-mysql", "aurora-postgresql"
HOST = "db.cluster-x.ap-northeast-2.rds.amazonaws.com"
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def ns(moment: datetime) -> int:
    return (moment - _EPOCH) // timedelta(microseconds=1) * 1000


def config(engine: str = MYSQL, **cutback: Any) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1",
                   "kinesis_stream_arn": "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"},
        "target": {"engine": engine, "host": HOST, "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
        "rollback": cutback,
    })


def mapping(key: str, classification: Classification, *warnings: str,
            unreplicated: tuple[str, ...] = ()) -> TableMapping:
    return TableMapping(key, key, classification, warnings=warnings, unreplicated_source_columns=unreplicated)


def orphan(constraint: str, enforced: Optional[bool], orphans: int, *, confirmed: int = 0, table: str = "app.orders",
           error: Optional[str] = None) -> OrphanScan:
    scan = OrphanScan(table, table, constraint, ("ref_id",), "app.customers", ("id",), enforced, rows_scanned=100,
                      orphans=orphans, samples=[(i,) for i in range(orphans)], error=error)
    scan.in_dsql = {str(i): "orphan in DSQL too" if i < confirmed else "parent exists in DSQL" for i in range(orphans)}
    return scan


def trigger(name: str) -> SavedTrigger:
    return SavedTrigger(f"app.{name}", "app.orders", f"CREATE DEFINER=`app`@`%` TRIGGER {name} BEFORE INSERT ON "
                        "orders FOR EACH ROW SET NEW.seen = 1", "", NOW, None)


def matched(hours_ago: float) -> Entry:
    """A match ``hours_ago``, valid as of the same moment."""
    at = NOW - timedelta(hours=hours_ago)
    return Entry("", at, ns(at), None, None)


def reloaded(table: str, hours_ago: float, *, done: bool = True, run_id: Optional[str] = "r1") -> Progress:
    """A resync's progress row for ``table``, started ``hours_ago`` and done a minute later (or not)."""
    started = NOW - timedelta(hours=hours_ago)
    finished = started + timedelta(minutes=1)
    return Progress(table, "done" if done else "upsert", None, 1_204_331, 0, started,
                    finished if done else started + timedelta(seconds=30), finished if done else None, run_id,
                    "ssm-user", "fp")


@dataclass
class Scenario:
    """What the fakes return. Counts are (before, after): after the second status look
    (``changes_at="recheck"``, D58) or after the freeze (``changes_at="freeze"``)."""

    engine: str = MYSQL
    frozen: bool = False
    tables: list[TableMapping] = field(default_factory=lambda: [
        mapping("app.customers", Classification.OK), mapping("app.items", Classification.OK),
        mapping("app.orders", Classification.OK_WITH_WARNINGS, "column note: written as text"),
        mapping("app.payments", Classification.OK)])
    holds: tuple[int, int] = (0, 0)
    dlq: tuple[int, int] = (0, 0)
    incomplete: tuple[int, int] = (0, 0)
    heartbeat: tuple[float, float] = (5.0, 5.0)         # seconds since run's heartbeat; over 60: run is down
    canary_lag: tuple[float, float] = (1.2, 1.2)        # how late the newest canary arrived
    # Seconds from the newest application change run applied to run's last status document (12 s
    # old): within 2 x canary_interval_seconds (20 s) the application still writes to DSQL.
    quiet: tuple[float, float] = (300.0, 300.0)
    changes_at: str = "freeze"
    entries: dict[str, Entry] = field(default_factory=lambda: {
        "app.customers": matched(2), "app.items": matched(3), "app.orders": matched(1), "app.payments": matched(4)})
    orphans: list[OrphanScan] = field(default_factory=list)
    settings: list[str] = field(default_factory=list)
    generators: list[Generator] = field(default_factory=list)
    saved: list[SavedTrigger] = field(default_factory=list)
    trigger_problems: dict[str, tuple[str, ...]] = field(default_factory=dict)
    verify: dict[str, Any] = field(default_factory=dict)       # run's status document, verify block
    progress: list[Progress] = field(default_factory=list)     # snapshot_progress rows
    resync: Optional[ResyncRun] = None                          # the newest resync's record
    resync_running: bool = False
    # The newest resync at the look right before the freeze (the second status look, as
    # ``changes_at="recheck"``): its record, whether it runs, and the progress rows then. None: the
    # same as at the first look.
    resync_later: Optional[tuple[Optional[ResyncRun], bool, list[Progress]]] = None
    reset_at: Optional[datetime] = None                         # the last checkpoint reset
    # The dead-letter purge record (dlq_purge.read), (before, after) as the counts.
    purges: tuple[dict[str, Any], dict[str, Any]] = field(default_factory=lambda: ({}, {}))
    # The target as the identity check sees it (§3.2): same, other or unknown.
    target: str = "same"
    collects: int = 0
    freezes: int = 0
    # cutback_log's apply rows, [started, finished, report]: a target frozen before has one that did
    # not finish (that is why rollback --apply runs again).
    applies: list[list[Any]] = field(default_factory=list)
    # The rows cutback_log.record wrote, (kind, document): a dry run's audit row (S44).
    recorded: list[tuple[str, Any]] = field(default_factory=list)
    # The commands in progress status's read finds (operation.read; batch B's review, B-C2).
    in_progress: list[Any] = field(default_factory=list)
    restore_error: Optional[str] = None                         # a saved trigger that cannot be created again
    restore_fails: tuple[str, ...] = ()                         # only these fail (restore_error, or a default)

    @property
    def dry_runs(self) -> int:
        return sum(1 for kind, _ in self.recorded if kind == cutback_log.DRY_RUN)

    def __post_init__(self) -> None:
        if self.frozen and not self.applies:
            self.applies.append([FROZEN_AT, None, {}])

    def count(self, pair: tuple[Any, Any]) -> Any:
        later = self.freezes > 0 if self.changes_at == "freeze" else self.collects > 1
        return pair[1] if later else pair[0]

    def resync_state(self) -> ResyncState:
        if self.resync_later is not None and self.collects > 1:
            self.resync, self.resync_running, self.progress = self.resync_later
            self.resync_later = None
        run = self.resync
        mine = [p for p in self.progress if run is not None and p.run_id == run.run_id]
        done = tuple(p.table_key for p in mine if p.finished)
        if run is not None and self.resync_running:
            current = next((p for p in mine if not p.finished), None)
            left = tuple(p for p in self.progress if not p.finished and p.table_key not in run.tables)
            return ResyncState(run, True, done, current, left)
        return ResyncState(run, False, done, None, tuple(p for p in self.progress if not p.finished))


def problems(engine: str = MYSQL, *, frozen: bool = False) -> Scenario:
    """Everything that can fail or warn, at once."""
    mysql = engine == MYSQL
    kind, seq = ("auto_increment", lambda t: None) if mysql else ("sequence", lambda t: f"app.{t}_id_seq")
    return Scenario(
        engine=engine, frozen=frozen,
        tables=[mapping("app.customers", Classification.OK), mapping("app.items", Classification.OK),
                mapping("app.orders", Classification.OK_WITH_WARNINGS, "column note: written as text",
                        "DSQL column nickname has no target column and is not replicated: its values are lost on "
                        "rollback", unreplicated=("nickname",)),
                mapping("app.payments", Classification.OK), mapping("app.audit", Classification.EXCLUDED),
                mapping("app.legacy", Classification.INFEASIBLE),
                mapping("app.new_table", Classification.UNMAPPED_NEW)],
        holds=(2, 2), dlq=(1, 1), incomplete=(1, 1),
        entries={
            "app.customers": matched(2),
            # Verified, different, never matched: it differed; it is not also "never verified".
            "app.orders": Entry("app.orders", None, None, NOW - timedelta(hours=1), {"missing": 3}),
            "app.payments": Entry("app.payments", NOW - timedelta(hours=5), ns(NOW - timedelta(hours=5)),
                                  NOW - timedelta(hours=1), {"extra": 1}),
        },
        # Two blocking FKs of app.orders (one remedy) with a non-blocking one between them.
        orphans=[orphan("fk_customer", True, 2), orphan("fk_store", False, 1, confirmed=1),
                 orphan("fk_product", None, 3),
                 orphan("fk_order", True, 0, table="app.items", error="permission denied"),
                 orphan("fk_region", True, 0, table="app.customers")],
        settings=["@@GLOBAL.foreign_key_checks is 0", "@@GLOBAL.unique_checks is 0"],
        generators=[Generator("app.orders", "id", kind, seq("orders"), 12, 5, 1012, dsql_identity=True),
                    Generator("app.customers", "id", kind, seq("customers"), 3, 4, None),
                    Generator("app.items", "id", kind, seq("items"), None, None, None, note="cannot be read"),
                    Generator("app.payments", "id", kind, seq("payments"), 9, 10, None, dsql_identity=True)],
        saved=[trigger("orders_bi"), trigger("orders_bu")] if mysql else [],
        trigger_problems={"app.orders_bi": ("uses a column the table no longer has: seen",),
                          "app.orders_bu": ("a trigger with this name exists; it is not replaced",)},
    )


class FakeDb:
    def __init__(self, mysql: bool) -> None:
        self.dialect = SimpleNamespace(is_mysql=mysql, meta=lambda name: f"_dfr_meta.{name}",
                                       ident=lambda name: f"`{name}`" if mysql else f'"{name}"')

    def fetchone(self, sql: str, params: Any = None) -> Any:
        if "status_cache" in sql:
            return None                       # nothing recorded there that a fake below does not give
        return ("dfr_admin@%",) if "CURRENT_USER" in sql else (7,)    # else: watermark rows changed since a match

    def fetchall(self, sql: str, params: Any = None) -> list[Any]:
        return []

    def execute(self, sql: str, params: Any = None) -> None:
        pass

    def rollback(self) -> None:
        pass

    def commit(self) -> None:
        pass

    def close(self) -> None:
        pass


def lease_state(s: Scenario) -> LeaseState:
    frozen = s.frozen or s.freezes > 0
    beat = s.count(s.heartbeat)
    return LeaseState("i-0abc:4123:1", "i-0abc", NOW - timedelta(days=3), NOW - timedelta(seconds=beat), beat, 60, 100,
                      FROZEN_AT if frozen else None, "dba@i-0abc:1:2" if frozen else None,
                      "rollback --apply" if frozen else None)


def catalogs(s: Scenario) -> CatalogState:
    mappings = MappingSet(s.engine, {m.source_key: m for m in s.tables}, NOW, NOW, NOW)
    return CatalogState(snapshot("dsql", POSTGRESQL), snapshot("target", s.engine), mappings)


def loaded(cfg: ReplicatorConfig, s: Scenario, *, check_triggers: bool = True,
           check_infeasible: bool = True) -> CatalogState:
    """``load_catalogs`` as rollback calls it: an infeasible table under on_infeasible: fail
    stops a caller that asks for the check, as the real one does (run's action, exit 2)."""
    state = catalogs(s)
    if check_infeasible:
        enforce_infeasible_policy(state.mappings, cfg.mapping.on_infeasible)
    return state


STATUS_AT = NOW - timedelta(seconds=12)        # run's last status document
# status_cmd.Inputs' field of the last dry run: s3-status renames it in the same step (S45).
LAST_DRY_RUN = next(f.name for f in dataclasses.fields(status_cmd.Inputs) if f.name in ("last_dry_run_at",
                                                                                         "last_drill_at"))


def status_cache(s: Scenario) -> dict[str, Any]:
    quiet = s.count(s.quiet)
    return {
        "version": 1, "updated_at": STATUS_AT.isoformat(),
        "process": {"alive": True, "pid": 4123, "started_at": (NOW - timedelta(days=3)).isoformat()},
        "lag": {"canary_enabled": True, "canary_seconds": 1.8, "canary_stalled": False, "canary_writer_ok": True,
                "max_millis_behind": 1200, "last_applied_at": (STATUS_AT - timedelta(seconds=quiet)).isoformat()},
        "throughput": {"received_1m": 1300, "rows_1m": 1204 if quiet < 60 else 0, "rows_1h": 61330},
        "tables": dict(counts(catalogs(s).mappings)),
        "ledger": {"untracked_records": 5},
        "invariants": {"record_balance_ok": True, "record_balance": 0},
        **({"verify": s.verify} if s.verify else {}),
    }


IDENTITIES = {
    "same": identity.IdentityCheck("same", "ok", "target_same", f"{HOST}:3306/app, as the first init recorded"),
    "other": identity.IdentityCheck("other", "fail", "target_changed", "not the cluster the first init recorded: "
                                    "recorded app-fallback (app-fallback-1), now app-1, app-2"),
    "unknown": identity.IdentityCheck("unknown", "warn", "target_unsure", "cannot tell whether this is the cluster "
                                      "the first init recorded: recorded app-fallback (app-fallback-1), now app-1"),
}


def install(monkeypatch: pytest.MonkeyPatch, s: Scenario) -> None:
    def collect(cfg: ReplicatorConfig, db: Any, *, config_label: str, now: Optional[datetime] = None,
                sentinel_present: bool = False, sentinel_detail: Optional[str] = None) -> status_cmd.StatusReport:
        s.collects += 1
        holds = s.count(s.holds)
        frozen = lease_state(s).frozen_at is not None
        applied = (s.applies[-1][0], s.applies[-1][1]) if s.applies and frozen else None
        inputs = status_cmd.Inputs(lease_state(s), status_cache(s), 12.0, {}, NOW - timedelta(days=30),
                                   NOW - timedelta(days=60), holds, 130.0 if holds else None, s.count(s.dlq),
                                   {"open": 0, "complete": 9, "incomplete": s.count(s.incomplete)},
                                   last_apply=applied, in_progress=list(s.in_progress),
                                   **{LAST_DRY_RUN: NOW - timedelta(days=3)})
        return status_cmd.assemble(cfg, inputs, config_label=config_label, now=NOW)

    def start(db: Any, kind: str, report: Any) -> int:
        s.applies.append([NOW, None, report])
        return len(s.applies)

    def finish(db: Any, entry: int, report: Any, actions: Any = None) -> None:
        s.applies[-1][1] = NOW
        s.applies[-1][2] = report

    def record(db: Any, kind: str, report: Any, actions: Any = None) -> int:
        s.recorded.append((kind, json.loads(json.dumps(report, default=str))))
        return len(s.recorded)

    def last(db: Any, kind: str, *, finished: bool = True) -> Optional[cutback_log.Entry]:
        rows = [r for r in s.applies if r[1] is not None or not finished] if kind == cutback_log.APPLY else []
        if not rows:
            return None
        started, ended, report = rows[-1]
        return cutback_log.Entry(len(s.applies), kind, started, ended, report or {}, None)

    def freeze(db: Any, who: str, reason: str) -> tuple[LeaseState, bool]:
        s.freezes += 1
        return lease_state(s), not s.frozen

    def restore(db: Any) -> list[RestoreAction]:
        def fails(t: SavedTrigger) -> bool:
            return t.name in s.restore_fails if s.restore_fails else s.restore_error is not None

        error = s.restore_error or "1142 (42000): TRIGGER command denied to user 'dfr_admin'"
        return [RestoreAction(t.name, t.table_key, not fails(t), t.definer,
                              None if fails(t) else "`dfr_admin`@`%`", error if fails(t) else None)
                for t in s.saved]

    def compatibility(db: Any, saved: list[SavedTrigger], target: Any) -> list[TriggerCheck]:
        return [TriggerCheck(t.name, t.table_key, s.trigger_problems.get(t.name, ()), t.definer) for t in saved]

    fakes: dict[tuple[Any, str], Callable[..., Any]] = {
        (cutback_cmd.schema, "require_current"): lambda db: 1,
        (cutback_cmd.lease, "read_state"): lambda db, **kw: lease_state(s),
        (cutback_cmd.lease, "freeze"): freeze,
        (cutback_cmd.status_cmd, "collect"): collect,
        (cutback_cmd, "load_catalogs"): lambda cfg, db, **kw: loaded(cfg, s, **kw),
        (cutback_cmd.hold, "count"): lambda db: (s.count(s.holds), 130.0 if s.count(s.holds) else None),
        (cutback_cmd.dlq, "pending_count"): lambda db: s.count(s.dlq),
        (cutback_cmd.ledger, "counts"): lambda db: {"complete": 9, "open": 0, "incomplete": s.count(s.incomplete)},
        (cutback_cmd.canary, "read_live"): lambda db: Live(s.count(s.canary_lag), 3.0),
        (cutback_cmd.verify_log, "entries"): lambda db, keys=None: s.entries,
        (cutback_cmd.verify_log, "changes_since"): lambda db, key, ts: 0,
        (cutback_cmd, "get_status"): lambda db, key: {"tables": 4, "accepted_mismatch": ["app.orders"]},
        (cutback_cmd.integrity, "scan_orphans"): lambda *a, **kw: s.orphans,
        (cutback_cmd.integrity, "global_settings"): lambda db: s.settings,
        (cutback_cmd.integrity, "trigger_compatibility"): compatibility,
        (cutback_cmd.sequences, "plan"): lambda *a, **kw: s.generators,
        (cutback_cmd.triggers, "saved"): lambda db, **kw: s.saved,
        (cutback_cmd.triggers, "restore"): restore,
        (cutback_cmd.cutback_log, "record"): record,
        (cutback_cmd.cutback_log, "start"): start,
        (cutback_cmd.cutback_log, "update"): lambda *a, **kw: None,
        (cutback_cmd.cutback_log, "finish"): finish,
        (cutback_cmd.cutback_log, "last"): last,
        (snapshot_progress, "all_progress"): lambda db: list(s.progress),
        (cutback_cmd.resync_run, "current"): lambda db: s.resync,
        (cutback_cmd.resync_run, "state"): lambda db, *, now, unit_active=None: s.resync_state(),
        (cutback_cmd.init_record, "reset_at"): lambda db: s.reset_at,
        (cutback_cmd.dlq_purge, "read"): lambda db: dict(s.count(s.purges)),
        (cutback_cmd.identity, "load"): lambda db: None,
        (cutback_cmd.identity, "read_server"): lambda db: identity.ServerIdentity(None, (), None),
        (cutback_cmd.identity, "compare"): lambda record, server, **kw: IDENTITIES[s.target],
        (cutback_cmd, "_resync_unit_active"): lambda: None,
        (cutback_cmd, "_now"): lambda: NOW,
    }
    for (owner, name), fake in fakes.items():
        monkeypatch.setattr(owner, name, fake)


def unreachable(cfg: ReplicatorConfig) -> Any:
    raise ConnectionError("timeout")     # DSQL down: the orphans DSQL does not enforce stay unconfirmed


def services() -> Any:
    return SimpleNamespace(open_dsql=unreachable,
                           sentinel=lambda cfg: SimpleNamespace(sentinel_path=Path("/nonexistent/sentinel")),
                           identity=SimpleNamespace(owner_id="i-0abc:1:2"))


def cutback(monkeypatch: pytest.MonkeyPatch, s: Scenario, mode: str = "dry-run", *, as_json: bool = False,
            restore_triggers: bool = True, verbose: bool = False, stdin: Optional[io.StringIO] = None,
            gate: Any = None, out: Optional[io.StringIO] = None, color: bool = False,
            margin: Optional[int] = None, **options: Any) -> tuple[int, str]:
    """``run_cutback`` on the scenario, without a terminal (stdin a pipe) unless ``stdin`` is one;
    the checks take 4 s. ``gate``: the CLI's (``--verify``'s question); ``out``: a terminal's;
    ``color``: the CLI's color decision; ``margin``: ``rollback.sequence_margin`` (None: its
    default)."""
    install(monkeypatch, s)
    monkeypatch.setenv("DFR_BY", "ssm-user")
    cfg = config(s.engine, restore_triggers=restore_triggers,
                 **({"sequence_margin": margin} if margin is not None else {}))
    db = FakeDb(s.engine == MYSQL)
    found = services()
    found.open_target = lambda cfg, admin=False: db
    out = io.StringIO() if out is None else out
    ticks = itertools.chain([0.0], itertools.repeat(4.0))
    code = run_cutback(cfg, found, config_label="/etc/dsql-fallback-replicator/config.yaml", out=out,
                       as_json=as_json, options=CutbackOptions(mode=mode, **options),  # type: ignore[arg-type]
                       clock=lambda: next(ticks), verbose=verbose, stdin=stdin or io.StringIO(), color=color,
                       **({"gate": gate} if gate is not None else {}))
    return code, out.getvalue()


# Where a remedy's commands start: the first command at indent 4, or the copy marker before a
# block of 2 or more lines (R-A of the 2026-12-08 output batch).
_BLOCK_START = re.compile(r"^    \S|^ *-- copy from here: ")


def screen_problems(text: str) -> list[str]:
    """``rendered_problems`` over a screen whose remedy notes are joined onto their label line, a
    note without commands followed by a blank line: a note wraps, a wrapped line of it can end in
    ``:`` before its end, and the item after a note without commands can have a line that does."""
    lines, joined, number = text.splitlines(), [], 0
    while number < len(lines):
        line = lines[number]
        number += 1
        label = re.match(r"^( *)(?:→|next:|then:)", line)
        if label:
            indent = len(label.group(1))
            while number < len(lines) and lines[number].strip() and not _BLOCK_START.match(lines[number]) \
                    and not re.match(r"^ *(?:→|next:|then:|More:)", lines[number]) \
                    and (indent == 0 or lines[number].startswith(" " * indent)):
                line += " " + lines[number].strip()
                number += 1
            joined.append(line)
            if not (number < len(lines) and _BLOCK_START.match(lines[number])):
                joined.append("")
            continue
        joined.append(line)
    return rendered_problems("\n".join(joined))


def checks(document: dict[str, Any], label: str) -> list[tuple[str, str]]:
    return [(c["state"], c["detail"]) for c in document["checks"] if c["label"] == label]


# --------------------------------------------------------------------------- the scenarios


def late() -> Scenario:
    """Records that arrived between the last check and the freeze (one remedy for all three)."""
    return Scenario(holds=(0, 2), dlq=(0, 1), incomplete=(0, 1), saved=[trigger("orders_bi")])


def changed() -> Scenario:
    """Records that arrived while the slow checks ran: --apply refuses even with --force (D58)."""
    return Scenario(holds=(0, 2), dlq=(0, 1), incomplete=(0, 1), changes_at="recheck")


def run_stopped() -> Scenario:
    """--force accepted a lag of 6.0s; run stopped while the slow checks ran (D95)."""
    return Scenario(canary_lag=(6.0, 6.0), heartbeat=(5.0, 3600.0), changes_at="recheck")


def dead_letters_grew(at: str) -> Scenario:
    """--force accepted 1 dead letter; there are 250 at the look right before the freeze
    (``recheck``) or only after it (``freeze``)."""
    return Scenario(dlq=(1, 250), changes_at=at)


def dsql_down() -> Scenario:
    """The likely real rollback: DSQL is down, run stopped, one dead letter; all accepted with --force."""
    return Scenario(heartbeat=(3600.0, 3600.0), dlq=(1, 1), saved=[trigger("orders_bi")])


def writes_started() -> Scenario:
    """No application change for 5 minutes at the first look; one 4 s before run's next status,
    right before the freeze (the application was started again, or another one still writes)."""
    return Scenario(quiet=(300.0, 4.0), changes_at="recheck")


RESYNC_UNIT = "dsql-fallback-replicator-resync"
RESYNC_BY = "bob"
RESYNC_AT = NOW - timedelta(minutes=4)          # bob's resync, started during the checks and questions


def resync_started(*, running: bool = True, first: Optional[ResyncRun] = None, first_running: bool = False,
                   first_rows: tuple[Progress, ...] = ()) -> Scenario:
    """bob started a resync of app.orders 4 minutes ago, after the first look: right before the
    freeze it is reloading app.orders, or (``running`` False) has ended (the CLI benchmark of
    2026-12-09, rank 2). ``first``, ``first_running``, ``first_rows``: the newest resync the
    first look found, whether it ran, and its progress rows (still there right before the freeze)."""
    finished = None if running else NOW - timedelta(minutes=1)
    run = ResyncRun("r2", RESYNC_BY, RESYNC_AT, ("app.orders",), {"app.orders": 4_000_000}, RESYNC_UNIT, finished,
                    None if running else "done")
    row = dataclasses.replace(reloaded("app.orders", 0.05, done=not running, run_id="r2"), by=RESYNC_BY)
    return Scenario(resync=first, resync_running=first_running, progress=list(first_rows),
                    resync_later=(run, running, [*first_rows, row]))


CHAR_KEY = "code: DSQL text key stored in a fixed-length bpchar column"


def unsearchable() -> Scenario:
    """app.items never matched because verify cannot search it for extra rows (D91); app.payments
    matched before its keys stopped mapping back, the day before: its row carries the date at
    every hour (matched 4 hours ago, it did only before 04:00 UTC)."""
    entries = {"app.customers": matched(2), "app.orders": matched(1), "app.payments": matched(26)}
    return Scenario(entries=entries, verify={"extra_rows_not_checked": {"app.items": CHAR_KEY,
                                                                        "app.payments": CHAR_KEY}})


def reloaded_since() -> Scenario:
    """Two tables reloaded by a resync after their match and not verified since: app.items half an
    hour ago, app.orders the day before (its row is dated at every hour). The reload's row was 80
    columns wide at any hour, 91 when dated (S27)."""
    return Scenario(entries={**Scenario().entries, "app.orders": matched(27)},
                    progress=[reloaded("app.items", 0.5), reloaded("app.orders", 26)])


def completed() -> Scenario:
    """A target whose rollback finished, by ssm-user, with its reason."""
    s = Scenario(frozen=True)
    s.applies = [[FROZEN_AT - timedelta(minutes=1), FROZEN_AT, {
        "by": "ssm-user", "reason": "DSQL incident INC-1",
        "trust": {"transactions": {"complete": 9, "open": 0, "incomplete": 0, "untracked_records": None},
                  "dlq_pending": 0, "holds": 0, "canary_lag_seconds": 1.2, "rpo_seconds": 1.2,
                  "last_application_change_at": None, "record_balance": {"ok": True, "difference": 0},
                  "baseline": {"tables": 4}, "tables": [], "not_replicated": {}}}]]
    return s


def failing_step() -> Scenario:
    """A trigger that cannot be created again: the freeze is done, a step after it failed."""
    return Scenario(saved=[trigger("orders_bi")], restore_error="1359 (HY000): Trigger already exists")


CASES: dict[str, tuple[Callable[[], Scenario], str, dict[str, Any]]] = {
    "dry run": (problems, "dry-run", {}),
    "dry run, PostgreSQL": (lambda: problems(POSTGRESQL), "dry-run", {}),
    "rollback without a terminal": (problems, "rollback", {}),
    "apply refused": (problems, "apply", {}),
    "apply --force": (problems, "apply", {"force": True}),
    "apply --force, PostgreSQL": (lambda: problems(POSTGRESQL), "apply", {"force": True}),
    "apply on a frozen target": (lambda: problems(frozen=True), "apply", {}),
    "dry run, a table that can never be verified": (unsearchable, "dry-run", {}),
    "dry run, tables reloaded and not verified since": (reloaded_since, "dry-run", {}),
    "apply, records arrived before the freeze": (late, "apply", {}),
    "apply --force, records arrived while checking": (changed, "apply", {"force": True}),
    "apply --force, run stopped while checking": (run_stopped, "apply", {"force": True}),
    "apply --force, accepted dead letters grew while checking": (lambda: dead_letters_grew("recheck"), "apply",
                                                                 {"force": True}),
    "apply --force, accepted dead letters grew before the freeze": (lambda: dead_letters_grew("freeze"), "apply",
                                                                    {"force": True}),
    "apply, triggers left for a DBA": (lambda: Scenario(saved=[trigger("orders_bi"), trigger("orders_bu")]), "apply",
                                       {"restore_triggers": False}),
    "apply --force, run down and a dead letter": (lambda: dsql_down(), "apply", {"force": True}),
    "dry run, the application still writes": (lambda: Scenario(quiet=(4.0, 4.0)), "dry-run", {}),
    "rollback without a terminal, the application still writes": (lambda: Scenario(quiet=(4.0, 4.0)), "rollback",
                                                                   {}),
    "apply --force, the application still writes": (lambda: Scenario(quiet=(4.0, 4.0)), "apply", {"force": True}),
    "apply --force, writes started while checking": (lambda: writes_started(), "apply", {"force": True}),
    "apply --force, a resync started while checking": (resync_started, "apply", {"force": True}),
    "apply, a resync started and ended while checking": (lambda: resync_started(running=False), "apply", {}),
    "dry run on a frozen target": (lambda: Scenario(frozen=True), "dry-run", {}),
    "dry run after a finished rollback": (completed, "dry-run", {}),
    "apply after a finished rollback": (completed, "apply", {}),
    "dry run, another cluster": (lambda: Scenario(target="other"), "dry-run", {}),
    "dry run, a clean target": (Scenario, "dry-run", {}),
    "apply, a clean target": (Scenario, "apply", {}),
    "apply, a step fails": (failing_step, "apply", {"reason": "DSQL incident INC-1"}),
    "dry run, a target the server cannot name": (lambda: Scenario(target="unknown"), "dry-run", {}),
}


def flat(text: str) -> str:
    """The text with its line breaks and indents as single spaces: a wrapped item reads whole; the
    relative times (``(4h 10s ago)``) left out, as two runs take them at different moments."""
    return " ".join(re.sub(r" \((?:in )?\d[^()]*?(?: ago)?\)", "", " ".join(text.split())).split())


def command_texts(document: dict[str, Any]) -> list[str]:
    found = [c["text"] for item in document["items"] for c in item["commands"]]
    return found + [c["text"] for c in document["next"]["commands"]]


@pytest.mark.parametrize("case", CASES)
def test_each_line_is_printed_once_and_nothing_is_left_out(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """With --verbose every check, remedy and step of the JSON report is on the screen, each line
    once (a command may follow two items); every command line runs as printed (R4, R5, D108)."""
    scenario, mode, options = CASES[case]
    _, text = cutback(monkeypatch, scenario(), mode, verbose=True, **options)
    # A first line (a verdict, an item, a heading) once; a command may follow two items, and a long
    # label stands alone on its line before each of its items.
    # The copy markers around each block of 2 or more commands (R-A) are the same lines each time.
    lines = Counter(line for line in text.splitlines() if line.strip() and not line.startswith("    ")
                    and not re.fullmatch(r"  [✓!✗·] \S.{14,}", line) and not is_copy_marker(line))
    assert [line for line, n in lines.items() if n > 1] == [], text
    assert screen_problems(text) == [], text

    _, raw = cutback(monkeypatch, scenario(), mode, as_json=True, **options)
    document = json.loads(raw)
    shown = flat(text)
    for item in document["items"]:
        # An item --force accepted says so in the document; on the screen its heading says it (S2).
        said = item["text"].replace(" (accepted with --force)", "").replace("(accepted with --force; ", "(")
        assert flat(said) in shown, item
        assert not item["note"] or flat(item["note"]) in shown, item
        for command in item["commands"]:
            assert "\n".join(wrap_command(command["text"])) in text, command
    for command in document["next"]["commands"]:
        assert "\n".join(wrap_command(command["text"])) in text, command
    from dsql_fallback_replicator.runnable import Command
    # A command marked confirmed in the document (a refusal's fix of the --apply typed, S4) carries it.
    marked = [c for item in document["items"] for c in item["commands"]] + document["next"]["commands"]
    assert command_problems([Command(c["text"], confirmed=c.get("confirmed", False)) for c in marked]) == []
    done = mode == "apply" and not document["refused"] and document["actions"]
    for check in document["checks"]:
        if done and (check["state"] in ("ok", "info") or (check["state"], check["label"]) == ("warn", "sequences")):
            # After the rollback the passed checks are in the JSON report only, and so is the sequence
            # warning: what it says was for the advance, which is done.
            continue
        assert flat(check["detail"]) in shown, check
    for action in document["actions"]:
        assert flat(cutback_cmd._action_text(action)) in shown, action
        if action["action"] == "trigger for a DBA":
            assert "\n".join(cutback_cmd._statement_lines(action["note"])) in text
            assert action["note"] in shown
    # The table of tables, where one is printed (after the rollback the trust report is its facts).
    for table in (document.get("trust") or {}).get("tables", []) if "last verified" in text else []:
        assert table["table"] in text


@pytest.mark.parametrize("case", CASES)
def test_no_screen_and_no_json_key_names_an_alarm(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """The alarms are gone (D48): no step 0, no alarm line in a dry run, the done screen or on a
    frozen target, and no ``alarms`` key in the report."""
    scenario, mode, options = CASES[case]
    for verbose in (False, True):
        _, text = cutback(monkeypatch, scenario(), mode, verbose=verbose, **options)
        assert "alarm" not in text.lower() and "  0. " not in text, text
    _, raw = cutback(monkeypatch, scenario(), mode, as_json=True, **options)
    assert "alarm" not in raw.lower()
    assert "alarms" not in json.loads(raw)


@pytest.mark.parametrize("case", CASES)
def test_no_screen_and_no_document_says_drill(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """S45: the rehearsal is the dry run wherever an operator reads it, and in what it records."""
    scenario, mode, options = CASES[case]
    for verbose in (False, True):
        _, text = cutback(monkeypatch, scenario(), mode, verbose=verbose, **options)
        assert "drill" not in text.lower(), text
    s = scenario()
    _, raw = cutback(monkeypatch, s, mode, as_json=True, **options)
    assert "drill" not in raw.lower() and "drill" not in json.dumps(s.recorded).lower()


@pytest.mark.parametrize(("case", "painted"), [
    ("dry run", "dry run recorded: \x1b[1;31mrollback would refuse\x1b[0m: "),
    ("dry run, the application still writes", "dry run recorded: \x1b[1mrollback would proceed\x1b[0m"),
])
def test_the_rehearsal_s_outcome_is_painted(monkeypatch: pytest.MonkeyPatch, case: str, painted: str) -> None:
    """The line that answers "can I roll back?" carries its outcome's paint, as the real
    rollback's does: would refuse bold red, would proceed a plan, bold (V2-02; the review of the
    visual style v2, F2); the rest of the line, and the plain text, as they were."""
    scenario, mode, options = CASES[case]
    _, text = cutback(monkeypatch, scenario(), mode, color=True, **options)
    _, plain_text = cutback(monkeypatch, scenario(), mode, **options)
    assert text.splitlines()[0].startswith(painted), text
    assert plain(text) == plain_text


def test_the_command_module_says_dry_run_not_drill() -> None:
    assert "drill" not in Path(cutback_cmd.__file__).read_text(encoding="utf-8").lower()


@pytest.mark.parametrize("case", CASES)
def test_every_screen_fits_76_columns(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """S27: every line of every screen, the default and --verbose, at most 76 columns."""
    scenario, mode, options = CASES[case]
    for verbose in (False, True):
        _, text = cutback(monkeypatch, scenario(), mode, verbose=verbose, **options)
        assert [line for line in text.splitlines() if len(line) > 76] == [], text


# The trust table's clock, fixed: a match 2 hours old or more is of the day before and carries its
# date, whatever the time the test runs.
TRUST_NOW = datetime(2026, 12, 7, 1, 30, tzinfo=timezone.utc)
# Each "last verified" of the trust table (_when_verified): its state, its last match and its
# reload, in hours before TRUST_NOW, whether it differed, and the cell's pieces.
TRUST_KINDS: dict[str, tuple[Optional[str], Optional[float], Optional[float], bool, tuple[str, ...]]] = {
    "never": ("never", None, None, False, ("never",)),
    "verified today": ("verified", 1, None, False, ("00:30 UTC",)),
    "verified the day before": ("verified", 5, None, False, ("2026-12-06 20:30 UTC",)),
    "differs today": ("differs", 1, None, True, ("00:30 UTC", "(differs)")),
    "differs the day before": ("differs", 5, None, True, ("2026-12-06 20:30 UTC", "(differs)")),
    "differs, never matched": ("differs", None, None, True, ("never", "(differs)")),
    "differs, a document without states": (None, 5, None, True, ("2026-12-06 20:30 UTC", "(differs)")),
    "reloaded today": ("not_verified_since_reload", 1, 0.5, False,
                       ("reloaded", "01:00 UTC,", "not verified since")),
    "reloaded the day before": ("not_verified_since_reload", 27, 26, False,
                                ("reloaded", "2026-12-05 23:30 UTC,", "not verified since")),
    "before the reset, today": ("not_verified_since_reset", 1, None, False, ("00:30 UTC,", "before the last reset")),
    "before the reset, the day before": ("not_verified_since_reset", 5, None, False,
                                         ("2026-12-06 20:30 UTC,", "before the last reset")),
    "reloading": ("reloading", 5, None, False, ("reloading",)),
    "reload not finished": ("reload_unfinished", None, None, False, ("reload not finished",)),
}
UNCHECKED = "(extra rows unchecked)"


def trust_table(name: str, kind: str, *, unchecked: bool = False, since: Optional[int] = 7,
                warnings: int = 0) -> dict[str, Any]:
    """A row of the trust report's ``tables``, as cutback_cmd._trust builds it."""
    state, matched_hours, reload_hours, differs, _ = TRUST_KINDS[kind]

    def ago(hours: Optional[float]) -> Optional[str]:
        return None if hours is None else (TRUST_NOW - timedelta(hours=hours)).isoformat()

    table = {"table": name, "target": name, "classification": "ok", "last_verified_at": ago(matched_hours),
             "mismatching": differs, "changes_since_verified": since,
             "extra_rows_not_checked": CHAR_KEY if unchecked else None, "warnings": ["a warning"] * warnings,
             "trust": state, "reload_done_at": ago(reload_hours)}
    if state is None:
        del table["trust"]          # recorded by an older version: the mismatch says it differs
    return table


@pytest.mark.parametrize("kind", TRUST_KINDS)
@pytest.mark.parametrize("unchecked", [False, True])
def test_a_last_match_is_in_pieces_that_read_as_its_line(kind: str, unchecked: bool) -> None:
    """The pieces a wrapped cell never cuts; joined by spaces, the cell as it was."""
    pieces = TRUST_KINDS[kind][4] + ((UNCHECKED,) if unchecked else ())
    assert cutback_cmd._when_verified(trust_table("app.orders", kind, unchecked=unchecked), TRUST_NOW) == pieces


def trust_rows(lines: list[str]) -> list[list[str]]:
    """The trust table's lines after its header, by table: a name stands at column 2, alone on its
    line or at the start of its row; a line that goes on a row starts with spaces."""
    rows: list[list[str]] = []
    for line in lines[1:]:
        if line[2] != " ":
            rows.append([line])
        else:
            rows[-1].append(line)
    return rows


@pytest.mark.parametrize("name", ["app.t", "app.orders", "ecommerce.order_items", "s" * 12 + "." + "t" * 12,
                                  "s" * 12 + "." + "t" * 13, "ecommerce_demo.customer_loyalty_points",
                                  "s" * 30 + "." + "t" * 43, "s" * 64 + "." + "t" * 64])
@pytest.mark.parametrize("since", [None, 0, 7, 1_204_331, 999_999_999_999, 10 ** 12])
def test_the_trust_table_fits_76_columns_whatever_it_holds(name: str, since: Optional[int]) -> None:
    """S27, H29: every line of the --verbose trust table is at most 76 columns, with every kind of
    last match, with and without "(extra rows unchecked)", names from 5 to 129 characters (64 + 1
    + 64) and counts up to 10^12; only a name alone on its line may be longer. A name of more than
    25 characters stands alone, its row below it; the last match goes on below at its column, a
    piece (a time, a note in brackets, "not verified since") never cut. The header and the order
    of the columns are as they were."""
    kinds = list(itertools.product(TRUST_KINDS, (False, True)))
    mixed = [trust_table(name if n % 2 else f"app.t{n}", kind, unchecked=unchecked, since=since,
                         warnings=12 if unchecked else 0) for n, (kind, unchecked) in enumerate(kinds)]
    for tables in (mixed, [dict(t, table=name) for t in mixed]):
        heading, lines = cutback_cmd._trust_section({"tables": tables}, {}, verbose=True, now=TRUST_NOW)
        text = "\n".join(lines)
        assert heading == "trust report:" and rendered_problems(text, strict_width=True) == [], text
        assert [line for line in lines if len(line) > 76 and line != f"  {name}"] == [], text
        assert lines[0].split() == ["table", "last", "verified", "changed", "since", "warnings"]
        rows = trust_rows(lines)
        assert len(rows) == len(tables), text
        for table, row in zip(tables, rows):
            key = table["table"]
            alone = row[0] == f"  {key}"
            assert row[0].split()[0] == key, text                  # whole, at the start of its row
            assert not alone or len(key) > 21, text                # up to 21 characters, on its row at any count
            assert alone or len(key) <= 25, text
            values, more = (row[1], row[2:]) if alone else (row[0], row[1:])
            assert values.split()[-2:] == [f"{since:,}" if since is not None else "-",
                                           "12" if table["extra_rows_not_checked"] else "-"], text
            # The cell: from its column to the counts, then the lines below the row at that column.
            column = len(values) - len(values[2 + (0 if alone else len(key)):].lstrip())
            assert all(line[:column].strip() == "" and line[column] != " " for line in more), text
            parts = [values[column:].rsplit(None, 2)[0], *(line[column:] for line in more)]
            left = list(cutback_cmd._when_verified(table, TRUST_NOW))
            for part in parts:                                      # whole pieces, in their order
                taken = [left.pop(0)]
                while " ".join(taken) != part and left:
                    taken.append(left.pop(0))
                assert " ".join(taken) == part, (part, text)
            assert left == [], text
        assert "2026-12-06 20:30 UTC" in text and "2026-12-05 23:30 UTC," in text and "00:30 UTC" in text


def test_a_trust_table_whose_rows_fit_is_as_it_was() -> None:
    """The common case is unchanged: short names, the last matches of today, a row a line."""
    tables = [trust_table("app.customers", "verified today"), trust_table("app.items", "never", since=None),
              trust_table("app.orders", "differs today", since=1_204_331, warnings=1)]
    _, lines = cutback_cmd._trust_section({"tables": tables}, {}, verbose=True, now=TRUST_NOW)
    assert lines == ["  table          last verified        changed since  warnings",
                     "  app.customers  00:30 UTC                        7         -",
                     "  app.items      never                            -         -",
                     "  app.orders     00:30 UTC (differs)      1,204,331         1"]


def test_a_statement_for_a_dba_wraps_outside_its_quotes() -> None:
    statement = ("CREATE DEFINER=`app`@`%` TRIGGER orders_bi BEFORE INSERT ON orders FOR EACH ROW SET NEW.note = "
                 "'a long literal that must stay on one line whatever happens'")
    lines = cutback_cmd._statement_lines(statement)
    assert lines == ["  CREATE DEFINER=`app`@`%` TRIGGER orders_bi BEFORE INSERT ON orders FOR",
                     "    EACH ROW SET NEW.note =",
                     "    'a long literal that must stay on one line whatever happens'"]
    assert " ".join(line.strip() for line in lines) == statement


def test_the_command_has_no_alarm_left() -> None:
    assert "alarm" not in Path(cutback_cmd.__file__).read_text(encoding="utf-8").lower()


def test_json_keeps_the_documents_keys_and_adds_the_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    """--json is additive (§3.9): today's keys, plus the header, the items and next; only the
    alarms key is gone."""
    before = {"schema_version", "replicator_version", "config", "mode", "engine", "forced", "refused", "would_apply",
              "frozen_at", "verdict", "lag", "writes", "checks", "blockers", "orphans", "sequences", "triggers",
              "trust", "verify", "actions", "duration_seconds"}
    for mode in ("dry-run", "rollback", "apply"):
        _, raw = cutback(monkeypatch, problems(), mode, as_json=True)
        document = json.loads(raw)
        assert before <= set(document)
        assert {"generated_at", "replicator_build", "command", "exit_code", "items", "next", "summary"} <= set(document)
        assert document["command"] == "rollback" and isinstance(document["verdict"], dict)
        # rollback without a terminal, and with --json, is the dry run, and records it (S44).
        assert document["mode"] == ("apply" if mode == "apply" else "dry-run")
        assert document.get("recorded") is (True if mode != "apply" else None)
    assert document["summary"].startswith("rollback refused: ")


# --------------------------------------------------------------------------- the default and --verbose screens


def at(moment: datetime) -> str:
    return f"{moment.astimezone(timezone.utc):%H:%M} UTC" if moment.date() == NOW.date() else \
        f"{moment.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC"


class _TerminalIn(io.StringIO):
    """A terminal's standard input; standard output stays a pipe (``dfr rollback | tee``)."""

    def isatty(self) -> bool:
        return True


def test_a_clean_rollback_under_a_pipe_says_why_it_was_the_dry_run(monkeypatch: pytest.MonkeyPatch) -> None:
    """``dfr rollback | tee`` at a terminal: D35 keeps asking only when both ends are one, so it is the
    dry run, recorded (S44); "nothing to do now" gives way to why, and to dfr rollback without the
    pipe (the benchmark review of 2026-12-09, rank 10). --json and the --dry-run typed say nothing."""
    monkeypatch.delenv("DFR_NO_PROMPT", raising=False)
    s = Scenario()
    code, text = cutback(monkeypatch, s, "rollback", stdin=_TerminalIn(""))
    assert code == 0 and [kind for kind, _ in s.recorded] == [cutback_log.DRY_RUN]
    assert text.endswith(
        "\n"
        "next: stdout is not a terminal (a pipe?); on the day of a real rollback,\n"
        "stop the application's writes to DSQL first, then run it without the pipe,\n"
        "which asks before each step (getting started, The real rollback):\n"
        "    dfr rollback\n"
        "\n"
        "More: dfr rollback --dry-run --verbose (7 checks passed)\n")
    assert "nothing to do now" not in text and screen_problems(text) == []
    assert rendered_problems(text, strict_width=True) == []
    # The rehearsal typed as one, and a pipe without a terminal, keep their words.
    for mode, stdin in (("dry-run", _TerminalIn("")), ("rollback", None)):
        assert "next: nothing to do now;" in cutback(monkeypatch, Scenario(), mode, stdin=stdin)[1], mode


def test_a_clean_dry_run_is_recorded_and_names_no_command_to_confirm(monkeypatch: pytest.MonkeyPatch) -> None:
    """§7.4: the verdict says it was recorded and that nothing else changed; it asks nothing, so no
    command carries a confirmation (S4, S44)."""
    s = Scenario()
    code, text = cutback(monkeypatch, s)
    assert code == 0
    oldest = at(NOW - timedelta(hours=4))
    assert text == (
        "dry run recorded: rollback would proceed (checks took 4s);\n"
        "nothing changed on the target\n"
        f"trust report: 4 tables verified, the oldest match {oldest}\n"
        "\n"
        "plan:\n"
        # The target named (qw11 of the 2026-12-09 CLI benchmark): its id, Region and account.
        "  · first, freeze replication: run stops (exit code 4) and db\n"
        "    (ap-northeast-2, account 111122223333) belongs to the application\n"
        "  · nothing to change in the target's sequences or triggers\n"
        # What the real rollback needs, in place of no next at all (the 2026-12-07 output
        # review, findings F10 and NS15): no command, as a dry run that passed has none. One
        # blank line before it (R-D of the 2026-12-08 output batch).
        "\n"
        "next: nothing to do now; on the day of a real rollback, stop the\n"
        "application's writes to DSQL first, then roll back in a terminal, which asks\n"
        "before each step (getting started, The real rollback)\n"
        "\n"
        "More: dfr rollback --dry-run --verbose (7 checks passed)\n")
    assert [kind for kind, _ in s.recorded] == [cutback_log.DRY_RUN] and s.freezes == 0
    assert screen_problems(text) == [] and rendered_problems(text, strict_width=True) == []
    _, verbose = cutback(monkeypatch, Scenario(), verbose=True)
    lines = verbose.splitlines()
    assert lines[:3] == ["dfr 0.1.0 rollback: /etc/dsql-fallback-replicator/config.yaml",
                         "dry run recorded: rollback would proceed (checks took 4s);",
                         "nothing changed on the target"]
    assert "  ✓ holds         none" in lines and "trust report:" in lines
    assert lines[lines.index("trust report:") + 1].split() == ["table", "last", "verified", "changed", "since",
                                                               "warnings"]
    assert "  transactions    9 complete · 0 open · 0 incomplete (no completeness" in lines
    assert "More:" not in verbose


def test_a_dry_run_given_set_says_so_on_its_screen_and_its_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """``rollback --dry-run --set rollback.lag_threshold_seconds=86400`` said "would proceed" on
    stdout and in its row with nothing of the value: the note is on stderr, which a ``| tee`` copy
    loses (the review of the safety batch, W13). The verdict says it, the row and --json keep the
    values (redacted, as the note); without --set neither has the key."""
    s = Scenario()
    code, text = cutback(monkeypatch, s, overrides=("rollback.lag_threshold_seconds=86400",))
    assert code == 0
    assert text.splitlines()[:4] == [
        "dry run recorded: rollback would proceed (checks took 4s); nothing changed",
        "on the target; rehearsed with --set rollback.lag_threshold_seconds=86400",
        "(this command only; a rollback runs without it)",
        f"trust report: 4 tables verified, the oldest match {at(NOW - timedelta(hours=4))}"], text
    assert screen_problems(text) == [] and rendered_problems(text, strict_width=True) == []
    [(kind, row)] = s.recorded
    assert kind == cutback_log.DRY_RUN and row["overrides"] == ["rollback.lag_threshold_seconds=86400"]
    s = Scenario()
    code, raw = cutback(monkeypatch, s, as_json=True, overrides=("rollback.lag_threshold_seconds=86400",))
    document = json.loads(raw)
    assert document["overrides"] == ["rollback.lag_threshold_seconds=86400"]
    assert "rehearsed with --set rollback.lag_threshold_seconds=86400" in document["summary"]
    s = Scenario()
    code, raw = cutback(monkeypatch, s, as_json=True)
    assert "overrides" not in json.loads(raw) and "overrides" not in s.recorded[0][1]
    assert "rehearsed with" not in cutback(monkeypatch, Scenario())[1]


def test_a_refusing_dry_run_is_recorded_and_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    """Recorded whatever the verdict (S44); the items carry their commands, none confirmed."""
    s = Scenario(dlq=(1, 1))
    code, text = cutback(monkeypatch, s)
    assert code == 1 and s.dry_runs == 1
    lines = text.splitlines()
    assert lines[:2] == ["dry run recorded: rollback would refuse: 1 check fails (checks took 4s);",
                         "nothing changed on the target"]
    assert lines[2] == "  ✗ dead letters  1 record was not applied"
    assert lines[3] == "                  → see it, fix the cause, then replay it:"
    assert "--apply" not in text and "--yes" not in text
    # Rehearse again once fixed: a text-only next, the JSON's stays empty (finding F10); the other
    # way out, accepting on the day, is a line of prose with no command to copy (S12).
    assert text.endswith("next: fix the items above, then rehearse again:\n    dfr rollback --dry-run\n"
                         "\n"                       # a command not between markers (V2-04)
                         "Or, on the day of a real rollback, accept it on purpose: in a terminal, the\n"
                         "rollback asks before it accepts it\n"
                         "\n"
                         "More: dfr rollback --dry-run --verbose (6 checks passed)\n")
    _, verbose = cutback(monkeypatch, Scenario(dlq=(1, 1)), verbose=True)
    assert "  ✓ lag           1.2s (threshold 5s; last canary 3s ago), shards up to\n                  1,200 ms" \
        in verbose


def test_a_dry_run_names_the_commands_in_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch B's review, B-C2: a rehearsal takes no lock, so another rollback at its questions
    refuses nothing; it says so, as an info item (as dfr and status show it), and its document
    has status's optional ``in_progress``. None: no item, no key."""
    from dsql_fallback_replicator.meta import operation

    alice = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                 session=7, phase="at its questions", since=NOW - timedelta(minutes=3))
    code, text = cutback(monkeypatch, Scenario(in_progress=[alice]))
    assert code == 0 and text.startswith("dry run recorded: rollback would proceed")
    flat = " ".join(text.split())
    at = cutback_cmd.when(alice.since, NOW, ago=False)              # type: ignore[arg-type]
    assert (f"· in progress dfr rollback by alice since {at}, at its questions; a rollback, resync or teardown is "
            "refused until it ends → it waits for an answer and has changed nothing: ask alice to answer it or "
            "press Ctrl-C in its terminal, or stop pid 4242 on ip-10-0-1-5 once you know it was left there (its "
            "lock ends with it); then see where it stands: dfr status") in flat, text
    assert rendered_problems(text, strict_width=True) == []
    # One left over: --verbose only.
    left = replace(alice, stale=True)
    _, quiet = cutback(monkeypatch, Scenario(in_progress=[left]))
    assert "left over" not in quiet
    _, verbose = cutback(monkeypatch, Scenario(in_progress=[left]), verbose=True)
    assert "· left over" in verbose and "ended without finishing; it was at its questions and changed nothing" in " ".join(
        verbose.split())
    _, document = cutback(monkeypatch, Scenario(in_progress=[alice]), as_json=True)
    found = json.loads(document)
    assert found["in_progress"] == [json.loads(json.dumps(alice.as_json(), default=str))]
    assert any(check["label"] == "in progress" and check["state"] == "info" for check in found["checks"])
    _, plain_text = cutback(monkeypatch, Scenario())
    assert "in progress" not in plain_text
    assert "in_progress" not in json.loads(cutback(monkeypatch, Scenario(), as_json=True)[1])


@pytest.mark.parametrize(("make", "code"), [(Scenario, 0), (lambda: Scenario(dlq=(1, 1)), 1),
                                            (lambda: Scenario(target="other"), 2),
                                            (lambda: Scenario(quiet=(4.0, 4.0)), 0)])
@pytest.mark.parametrize("mode", ["dry-run", "rollback"])
@pytest.mark.parametrize("as_json", [False, True])
def test_every_dry_run_records_one_row_and_changes_nothing_else(monkeypatch: pytest.MonkeyPatch, make: Any,
                                                                code: int, mode: str, as_json: bool) -> None:
    """--dry-run, and rollback without a terminal or with --json (S44): one dry_run row with the
    document, whatever the verdict; no freeze, no apply row; nothing asked."""
    s = make()
    found, text = cutback(monkeypatch, s, mode, as_json=as_json)
    assert found == code
    [(kind, recorded)] = s.recorded
    assert kind == cutback_log.DRY_RUN and recorded["mode"] == "dry-run" and recorded["recorded"] is True
    assert (s.freezes, len(s.applies)) == (0, 0)
    assert "Type " not in text
    if as_json:
        document = json.loads(text)
        assert (document["mode"], document["recorded"], document["exit_code"]) == ("dry-run", True, code)
        assert document["summary"].startswith("dry run recorded: rollback would ")
        assert document["next"]["commands"] == []


def test_a_frozen_target_records_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing is left to rehearse: what is left, and no row (S44)."""
    for make in (lambda: Scenario(frozen=True), completed):
        for mode in ("dry-run", "rollback"):
            s = make()
            code, raw = cutback(monkeypatch, s, mode, as_json=True)
            assert code == 0 and s.recorded == [] and s.freezes == 0
            assert json.loads(raw)["recorded"] is False


def test_the_done_screen_says_what_to_do_now_and_nothing_else(monkeypatch: pytest.MonkeyPatch) -> None:
    """H31: the verdict, what the application's database still needs, and dfr stop --disable. No
    alarm block, no internal names (``_dfr_meta.lease: not frozen → …``), no tables item."""
    code, text = cutback(monkeypatch, problems(), "apply", force=True)
    assert code == 0
    assert text.startswith("rollback complete (--force: 16 checks accepted):\n"         # at its clause (V2-03)
                           "the target is the application's database now\n"
                           "  ! target        db.cluster-x.ap-northeast-2.rds.amazonaws.com: before it\n")
    # The steps in the order the target item gives them, the one command for the first (F18).
    assert text.endswith("next: keep the replicator off at boot, make the target production-ready (the\n"
                         "target item above), then point the application at it:\n    dfr stop --disable\n"
                         "\n"
                         "More: dfr rollback --verbose\n")
    assert "_dfr_meta." not in text and "  · tables" not in text and "excluded" not in text
    assert text.count("review them before the application writes") == 1      # one remedy for the three
    code, clean = cutback(monkeypatch, Scenario(), "apply")
    assert code == 0 and clean == (
        "rollback complete: the target is the application's database now\n"
        f"  ! target  {HOST}: before it takes\n"
        "            the load: deletion protection, backup retention, readers,\n"
        "            monitoring (runbook, Rolling back to Aurora)\n"
        "\n"
        "next: keep the replicator off at boot, make the target production-ready (the\n"
        "target item above), then point the application at it:\n"
        "    dfr stop --disable\n"
        "\n"
        "More: dfr rollback --verbose\n")
    _, verbose = cutback(monkeypatch, Scenario(), "apply", verbose=True)
    assert f"  ✓ replication frozen at {at(FROZEN_AT)}" in verbose.splitlines()
    assert "_dfr_meta." not in verbose


def test_the_done_screen_of_a_clone_says_deletion_protection_is_on(monkeypatch: pytest.MonkeyPatch) -> None:
    from dsql_fallback_replicator import startup

    monkeypatch.setattr(startup, "_made_by_clone", lambda cfg: True)
    _, text = cutback(monkeypatch, Scenario(), "apply")
    assert "deletion protection is on (dfr setup clone); before it takes the load: backup retention, readers, " \
           "monitoring (runbook, Rolling back to Aurora)" in flat(text)


def test_a_step_that_fails_leaves_the_rollback_unfinished(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = cutback(monkeypatch, failing_step(), "apply", reason="DSQL incident INC-1")
    assert code == 1
    lines = text.splitlines()
    assert lines[0] == "rollback not finished: 1 step failed; replication stays frozen"
    assert flat(lines[1] + lines[2]) == ("✗ step trigger app.orders_bi not restored: 1359 (HY000): Trigger already "
                                         "exists")
    assert "steps:" not in lines
    # Every "finish it" is dfr rollback (S4): in a terminal it shows what is left and asks.
    assert text.endswith("next: fix the cause, then finish it in a terminal (it shows what is left,\n"
                         "then asks):\n"
                         "    dfr rollback\n"
                         "\n"
                         "More: dfr rollback --verbose\n")
    _, verbose = cutback(monkeypatch, failing_step(), "apply", reason="DSQL incident INC-1", verbose=True)
    steps = verbose.split("\nsteps:\n", 1)[1].splitlines()
    assert steps[:3] == [f"  ✓ replication frozen at {at(FROZEN_AT)}",
                         "  ✓ at the freeze: 0 held · 0 dead letters · 0 incomplete transactions",
                         "  ✗ trigger app.orders_bi not restored: 1359 (HY000): Trigger already exists"]


def test_a_frozen_target_says_who_rolled_back_and_why(monkeypatch: pytest.MonkeyPatch) -> None:
    """§3.11: the last apply from cutback_log; its trust report with --verbose; nothing to do."""
    code, text = cutback(monkeypatch, completed())
    assert code == 0
    verdict, rest = text.split("next: ", 1)
    assert flat(verdict) == f"rollback completed at {at(FROZEN_AT)} by ssm-user (reason: DSQL incident INC-1); " \
                            "replication is frozen"
    # What to do then, with its command, in place of a colon that led to a citation (F16, NS16).
    assert rest == ("nothing to do now; to replicate into it again, see\n"
                    "(runbook, Returning to DSQL after a rollback); once the fallback is no\n"
                    "longer needed, take it down (it shows what it removes, then asks):\n"
                    "    dfr teardown\n"
                    "\n"
                    "More: dfr rollback --verbose\n")
    _, verbose = cutback(monkeypatch, completed(), verbose=True)
    assert "  baseline        row counts matched in 4 tables at first init" in verbose.splitlines()
    s = Scenario(frozen=True)
    _, unfinished = cutback(monkeypatch, s)
    # What is left, counted (finding F17).
    assert unfinished.startswith("rollback not finished: replication is frozen; 1 step is left\n")
    assert "left to do:\n  · record the rollback as finished (nothing to change in the target's\n" \
           "    sequences or triggers)\n" in unfinished
    assert "next: finish it in a terminal (it shows what is left, then asks):\n" \
           "    dfr rollback\n" in unfinished
    assert "--apply" not in unfinished and s.recorded == []
    # Its More is the dry run: in a terminal, dfr rollback --verbose would ask to finish it.
    assert unfinished.endswith("    dfr rollback\n\nMore: dfr rollback --dry-run --verbose\n")


def test_apply_again_after_a_finished_rollback_writes_no_row(monkeypatch: pytest.MonkeyPatch) -> None:
    s = completed()
    code, text = cutback(monkeypatch, s, "apply")
    assert code == 0 and len(s.applies) == 1 and s.freezes == 0
    assert text.splitlines()[0] == f"rollback already complete at {at(FROZEN_AT)}: nothing changed"
    assert text.endswith("take it down (it shows what it removes, then asks):\n    dfr teardown\n")
    _, raw = cutback(monkeypatch, completed(), "apply", as_json=True)
    document = json.loads(raw)
    assert document["already_complete"] and document["actions"] == [] and document["exit_code"] == 0
    # Every key of a rollback document is there (--json is additive), with what the finished one
    # recorded: who, why and its trust report at the freeze.
    assert {"verdict", "lag", "writes", "checks", "blockers", "orphans", "sequences", "triggers", "trust", "verify",
            "duration_seconds", "frozen_at"} <= set(document)
    assert (document["by"], document["reason"]) == ("ssm-user", "DSQL incident INC-1")
    assert document["trust"]["baseline"] == {"tables": 4}


def test_the_trust_report_lists_only_the_tables_to_look_at(monkeypatch: pytest.MonkeyPatch) -> None:
    """D34, H29: by default the tables that are not verified, each with its command; the others
    with --verbose only, in the per-table rows."""
    s = Scenario(entries={"app.customers": matched(2), "app.items": matched(3), "app.payments": matched(4)})
    _, text = cutback(monkeypatch, s)
    assert "app.customers" not in text and "app.payments" not in text and "trust report" not in text
    assert "  ✗ verified  1 table has never been verified against DSQL: app.orders\n" in text
    assert "    dfr verify --tables app.orders\n" in text
    _, verbose = cutback(monkeypatch, s, verbose=True)
    rows = verbose.split("trust report:\n", 1)[1].split("plan:", 1)[0].splitlines()
    # The table's rows, then the facts under it (finding F21).
    assert [row.split()[0] for row in rows[1:5]] == ["app.customers", "app.items", "app.orders", "app.payments"]
    assert rows[3].split()[1] == "never" and rows[5].startswith("  transactions ")


# --------------------------------------------------------------------------- what was printed twice


def test_checks_with_one_remedy_print_it_once(monkeypatch: pytest.MonkeyPatch) -> None:
    _, text = cutback(monkeypatch, problems())
    lines = text.splitlines()

    def where(part: str) -> int:
        return next(i for i, line in enumerate(lines) if part in line)

    assert where("@@GLOBAL.unique_checks is 0") == where("@@GLOBAL.foreign_key_checks is 0") + 1
    at = where("@@GLOBAL.unique_checks is 0") + 1
    assert lines[at].strip() == "→ fix these settings before the application writes"
    assert text.count("fix these settings") == 1
    # The two blocking FKs of app.orders are listed together, above their one remedy; the FK whose
    # orphans DSQL has too follows.
    assert where("app.orders.fk_customer") < where("app.orders.fk_product") < where("→ orphans are normal") \
        < where("app.orders.fk_store")
    assert text.count("orphans are normal") == 1


@pytest.mark.parametrize("engine", [MYSQL, POSTGRESQL])
def test_no_margin_advice_for_a_generator_the_rollback_does_not_move(monkeypatch: pytest.MonkeyPatch,
                                                                     engine: str) -> None:
    """InnoDB moved the AUTO_INCREMENT past the max by itself, so the rollback leaves it, and a
    larger rollback.sequence_margin would change nothing: no warning, no command (re-test P-16;
    spec 18-5). The same for a sequence already above the max."""
    mysql = engine == MYSQL
    kind, name = ("auto_increment", None) if mysql else ("sequence", "app.orders_id_seq")
    above = Generator("app.orders", "id", kind, name, 12, 5000, None, dsql_identity=True)
    _, text = cutback(monkeypatch, Scenario(engine=engine, generators=[above]))
    assert "! sequences" not in text and "sequence_margin" not in text


@pytest.mark.parametrize(("margin", "warned"), [(1000, True), (65536, False)])
def test_the_margin_advice_for_a_generator_the_rollback_moves(monkeypatch: pytest.MonkeyPatch, margin: int,
                                                              warned: bool) -> None:
    """A generator at or below the max goes to max + margin: then the margin matters, and below
    DSQL's large cache it is advised (spec 18-5). The one the rollback leaves is not counted."""
    moved = Generator("app.orders", "id", "sequence", "app.orders_id_seq", 12, 5, 12 + margin, dsql_identity=True)
    above = Generator("app.payments", "id", "sequence", "app.payments_id_seq", 9, 10, None, dsql_identity=True)
    _, text = cutback(monkeypatch, Scenario(engine=POSTGRESQL, generators=[moved, above]), margin=margin)
    assert ("! sequences DSQL generates 1 key column itself (app.orders.id (app.orders_id_seq)):" in flat(text)) \
        is warned
    assert ("    dfr config set rollback.sequence_margin=65536" in text.splitlines()) is warned
    assert "app.payments.id" not in flat(text).split("plan:", 1)[0]


def test_records_that_arrived_before_the_freeze_share_one_remedy(monkeypatch: pytest.MonkeyPatch) -> None:
    code, text = cutback(monkeypatch, late(), "apply")
    assert code == 0
    assert text.count("appeared between the last check and the freeze") == 3
    assert text.count("review them before the application writes") == 1


def test_a_table_that_differed_is_not_also_never_verified(monkeypatch: pytest.MonkeyPatch) -> None:
    """app.orders was verified once and differed: the remedy is to verify it again, not to wait
    for its first verification (rollback output in the MySQL E2E run listed it under both)."""
    _, raw = cutback(monkeypatch, problems(), as_json=True)
    document = json.loads(raw)
    assert checks(document, "verified") == [
        ("fail", "2 tables differed from DSQL at their last verification: app.orders, app.payments"),
        ("fail", "1 table has never been verified against DSQL: app.items")]
    # No pronoun without its noun ("to see the differences", re-test P-13): its command compares again.
    [differed] = [c for c in document["checks"] if c["label"] == "verified" and "differed" in c["detail"]]
    assert differed["action"] == "compare again, then decide which side is right"
    [orders] = [t for t in document["trust"]["tables"] if t["table"] == "app.orders"]
    assert orders["last_verified_at"] is None and orders["mismatching"] and orders["trust"] == "differs"


def test_a_baseline_accepted_on_the_cut_over_day_says_whether_verification_matched_it_since(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """Accepting the row-count difference of the cut over day is the expected way on: the trust
    report keeps the table under "not verified" (init did not verify it) and says whether the
    row-level verification has matched it since (a fact, with --verbose)."""
    accepted = ("not verified for 1 table accepted with different row counts: app.orders; matched by "
                "verification since:")
    _, text = cutback(monkeypatch, Scenario(), verbose=True)
    assert f"{accepted} 1 of 1" in flat(text)
    _, text = cutback(monkeypatch, problems(), verbose=True)
    assert f"{accepted} 0 of 1" in flat(text)


def test_a_table_that_only_differed_is_one_blocker(monkeypatch: pytest.MonkeyPatch) -> None:
    scenario = Scenario(entries={**Scenario().entries,
                                 "app.orders": Entry("app.orders", None, None, NOW, {"missing": 3})})
    _, raw = cutback(monkeypatch, scenario, as_json=True)
    assert [c["detail"] for c in json.loads(raw)["blockers"]] == [
        "1 table differed from DSQL at its last verification: app.orders"]


def test_a_table_that_can_never_be_verified_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    """D91: verify cannot search app.items for target rows DSQL lacks and records no match for
    it. Before, every pass recorded an empty mismatch: rollback said it differed and told the
    operator to verify it again, which never helps."""
    code, raw = cutback(monkeypatch, unsearchable(), as_json=True)
    document = json.loads(raw)
    assert code == 1
    assert checks(document, "verified") == [
        ("fail", "1 table can never be verified: verify found no missing or different rows but cannot search "
                 f"it for target rows DSQL lacks, so it records no match: app.items ({CHAR_KEY})"),
        ("fail", "1 table matched DSQL before, but later verifications could not search it for target rows "
                 f"DSQL lacks, so that match no longer speaks for it: app.payments ({CHAR_KEY})")]
    assert {c["action"] for c in document["blockers"] if c["label"] == "verified"} == {cutback_cmd.UNSEARCHABLE_ACTION}
    trust = {t["table"]: t["extra_rows_not_checked"] for t in document["trust"]["tables"]}
    assert trust == {"app.customers": None, "app.items": CHAR_KEY, "app.orders": None, "app.payments": CHAR_KEY}
    _, text = cutback(monkeypatch, unsearchable())
    assert "never been verified" not in text and "differed" not in text
    assert flat(text).count(cutback_cmd.UNSEARCHABLE_ACTION) == 1                  # one remedy for both lines
    _, verbose = cutback(monkeypatch, unsearchable(), verbose=True)
    [items] = [line for line in verbose.splitlines() if line.strip().startswith("app.items")]
    assert "never (extra rows unchecked)" in items


def test_orphans_are_not_vouched_for_by_a_table_verify_cannot_search(monkeypatch: pytest.MonkeyPatch) -> None:
    """D87 and D91: both tables matched DSQL an hour ago with no change since, so their
    verifications speak for the 10 orphans the 20 samples did not reach. Once verify cannot search
    app.orders for target rows DSQL lacks, that match does not rule out target-only child rows
    (a key that does not map back is often one), and verifying again cannot help."""
    recent = matched(1)

    def scenario(listed: dict[str, str]) -> Scenario:
        scan = OrphanScan("app.orders", "app.orders", "fk_customer", ("ref_id",), "app.customers", ("id",), False,
                          rows_scanned=100, orphans=30, samples=[(i,) for i in range(20)])
        scan.in_dsql = {str(i): "orphan in DSQL too" for i in range(20)}
        return Scenario(entries={k: recent for k in ("app.customers", "app.items", "app.orders", "app.payments")},
                        orphans=[scan], verify={"extra_rows_not_checked": listed} if listed else {})

    def orphans(listed: dict[str, str]) -> list[dict[str, Any]]:
        _, raw = cutback(monkeypatch, scenario(listed), as_json=True)
        return [c for c in json.loads(raw)["checks"] if c["label"] == "orphans" and "fk_customer" in c["detail"]]

    [vouched] = orphans({})
    assert vouched["state"] == "warn" and "matched DSQL at its last verification" in vouched["detail"]
    [refused] = orphans({"app.orders": CHAR_KEY})
    assert refused["state"] == "fail"
    assert refused["detail"].endswith(f"the child table cannot be searched for target rows DSQL lacks ({CHAR_KEY})")
    assert "verify" not in refused["action"] and "--force" in refused["action"] and refused["commands"] == []


def test_a_changed_definer_is_said_once(monkeypatch: pytest.MonkeyPatch) -> None:
    _, text = cutback(monkeypatch, late(), "apply", verbose=True)
    lines = text.splitlines()
    [number] = [i for i, line in enumerate(lines) if "trigger app.orders_bi restored" in line]
    note = ("DEFINER changed from `app`@`%` to `dfr_admin`@`%`; the trigger now runs with the rollback account's "
            "privileges")
    assert flat(" ".join(lines[number:number + 3])) == f"✓ trigger app.orders_bi restored: {note}"
    assert text.count("DEFINER changed") == 1
    _, raw = cutback(monkeypatch, late(), "apply", as_json=True)
    [action] = [a for a in json.loads(raw)["actions"] if a["action"] == "restore trigger"]
    assert (action["before"], action["after"], action["note"]) == (    # the report keeps every field
        "`app`@`%`", "`dfr_admin`@`%`", note)


def test_a_partial_restore_names_the_triggers_not_re_created_yet(monkeypatch: pytest.MonkeyPatch) -> None:
    """One of two triggers re-created as the rollback account: the look said so of the one, and
    named none of the other, which the finish re-creates as that account too (the review of the
    K6 patch, S9)."""
    def scenario() -> Scenario:
        return Scenario(saved=[trigger("orders_bi"), trigger("orders_bu")], restore_fails=("app.orders_bu",))

    code, text = cutback(monkeypatch, scenario(), "apply", reason="DSQL incident INC-1")
    assert code == 1
    assert ("1 trigger was re-created as dfr_admin@%, not as its definer (`app`@`%`): its body runs with "
            "dfr_admin@%'s privileges; app.orders_bu is not re-created yet (the failed step above)") in flat(text)
    assert screen_problems(text) == [], text
    _, raw = cutback(monkeypatch, scenario(), "apply", reason="DSQL incident INC-1", as_json=True)
    [look] = [item for item in json.loads(raw)["items"] if item["label"] == "triggers"]
    assert look["text"].endswith("; app.orders_bu is not re-created yet (the failed step above)")


# --------------------------------------------------------------------------- --force accepts values (D95)


def test_a_forced_lag_does_not_accept_run_stopping_before_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every lag failure is labelled "lag", and the tool tells operators to force it when DSQL is
    down. Before, a 6.0s lag accepted with --force also accepted run having stopped by the time of
    the freeze: "cutback complete", RPO 6.0s, and the changes still in Kinesis never applied."""
    code, raw = cutback(monkeypatch, run_stopped(), "apply", as_json=True, force=True)
    document = json.loads(raw)
    assert code == 1 and document["refused"] and not document["would_apply"] and document["actions"] == []
    assert checks(document, "lag") == [
        ("fail", "replication lag is at least 6.0s (threshold 5s), shards up to 1,200 ms behind"),
        ("fail", "now: run is not running: changes still in Kinesis are not being applied")]
    _, text = cutback(monkeypatch, run_stopped(), "apply", force=True)
    # The verdict says when it changed; the check says "now:" (finding F4); the first look's
    # failure is shown as accepted, above it.
    assert text.splitlines()[:3] == ["rollback refused: 1 check got worse during the checks; nothing changed",
                                     "  ! lag  replication lag is at least 6.0s (threshold 5s), shards up to 1,200",
                                     "         ms behind (accepted with --force)"]
    assert text.endswith("next: check again, and decide on what it finds now:\n    dfr rollback\n"
                         "\nMore: dfr rollback --verbose (6 checks passed)\n")
    assert "would proceed" not in text and "rollback complete" not in text


def test_a_lag_forced_the_same_way_stays_accepted_and_the_rpo_is_the_last_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same kind of lag failure right before the freeze is what --force accepted; the trust
    report's RPO is the lag right before the freeze, not the one of the first look."""
    code, raw = cutback(monkeypatch, Scenario(canary_lag=(6.0, 9.0), changes_at="recheck"), "apply", as_json=True,
                        force=True)
    document = json.loads(raw)
    assert code == 0 and not document["refused"]
    assert document["trust"]["rpo_seconds"] == document["trust"]["canary_lag_seconds"] == 9.0


def test_forced_dead_letters_that_grew_while_checking_refuse(monkeypatch: pytest.MonkeyPatch) -> None:
    """--force accepted the one dead letter the report showed, not 250."""
    code, raw = cutback(monkeypatch, dead_letters_grew("recheck"), "apply", as_json=True, force=True)
    document = json.loads(raw)
    assert code == 1 and document["refused"] and not document["would_apply"]
    assert checks(document, "dead letters") == [
        ("fail", "1 record was not applied"),
        ("fail", "now: 250 records were not applied")]
    _, text = cutback(monkeypatch, dead_letters_grew("recheck"), "apply", force=True)
    assert text.count("see them, fix the cause, then replay them") == 1     # one remedy for both
    assert "    dfr admin dlq replay --all\n" in text


def test_forced_dead_letters_that_grew_before_the_freeze_are_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    """After the freeze nothing changes: the counts it left are what the application starts with,
    and growth since the last look is warned about, accepted with --force or not."""
    code, raw = cutback(monkeypatch, dead_letters_grew("freeze"), "apply", as_json=True, force=True)
    document = json.loads(raw)
    assert code == 0
    assert ("warn", "249 appeared between the last check and the freeze (250 in all)") in checks(document,
                                                                                                "dead letters")
    assert document["trust"]["dlq_pending"] == 250
    _, text = cutback(monkeypatch, dead_letters_grew("freeze"), "apply", force=True, verbose=True)
    assert "  not applied     250 dead letters · 0 held" in text.splitlines()


@pytest.mark.parametrize(("first", "now", "worse"), [
    (None, None, False), (None, "behind", True), (None, "not_running", True),
    ("behind", "not_running", True), ("writer_failed", "not_running", True), ("canary_off", "not_running", True),
    ("not_running", "not_running", False),
    # While run is alive, the kinds of a lag are one class: a DSQL brownout flips the canary write.
    ("writer_failed", "behind", False), ("behind", "writer_failed", False), ("no_canary", "behind", False),
    ("not_running", "behind", False),          # run started again: changes are applied again
])
def test_a_forced_lag_is_compared_by_whether_run_is_alive(first: Optional[str], now: Optional[str],
                                                          worse: bool) -> None:
    """Refusing every change of kind refused each forced apply in a brownout after the slow scan,
    although "not written" and "too high" both mean run is alive and the lag is high or unknown."""
    assert (cutback_cmd._Quick(now, 0, 0, 0).worse_than(cutback_cmd._Quick(first, 0, 0, 0)) == {"lag"}) is worse


def test_a_check_that_fails_only_right_before_the_freeze_is_not_sent_to_force(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without --force: the first look passed and run stopped during the scan. "Fix them, or pass
    --force" would lead to a forced run that accepts run being down at its first look."""
    code, text = cutback(monkeypatch, Scenario(heartbeat=(5.0, 3600.0), changes_at="recheck"), "apply")
    assert code == 1
    assert text.splitlines()[0] == "rollback refused: 1 check got worse during the checks; nothing changed"
    assert "--force" not in text.split("next:", 1)[1]


def test_a_forced_apply_says_what_is_true_after_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """DSQL down, run stopped, one dead letter, all accepted with --force. The output used to start
    with the first look's "BROKEN replication is not running → systemctl start" and keep the
    accepted checks' remedies ("Start run and wait until `status` is READY.", "`admin dlq replay`")
    right above "Do not start run again"."""
    code, text = cutback(monkeypatch, dsql_down(), "apply", force=True)
    assert code == 0
    assert text.startswith("rollback complete (--force: 2 checks accepted):\n")
    # What is left to do: nothing that replicates (start, replay); disabling the unit is advice.
    assert "dfr start" not in text and "systemctl" not in text and "start run" not in text \
        and "dlq replay" not in text, text
    # An accepted check with nothing left to do is in its own section, under what it is (F20).
    assert "accepted with --force (recorded with the rollback): ! lag run is not running: changes still in " \
           "Kinesis are not being applied" in flat(text)
    assert "1 record was not applied (accepted with --force) → review them before the application writes: " \
           "dfr admin dlq" in flat(text)
    # A check about the target keeps its remedy: it still matters for the application's writes,
    # said in the past once the triggers are re-created (finding F5).
    assert "1 trigger was re-created as dfr_admin@%" in flat(text)
    assert "before the application writes, grant dfr_admin@% only what the trigger body needs" in flat(text)
    assert "will be re-created" not in text and "restore_triggers" not in text
    # The report keeps the checks as found, and its verdict is the first look's, which they were made on.
    _, raw = cutback(monkeypatch, dsql_down(), "apply", force=True, as_json=True)
    document = json.loads(raw)
    assert checks(document, "lag")[0][0] == "fail" and document["verdict"]["state"] == "BROKEN"
    [dead] = [c for c in document["checks"] if c["label"] == "dead letters"]
    assert dead["commands"] == ["dfr admin dlq", "dfr admin dlq replay --all"]


def test_the_report_has_one_moment_after_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """The lag block next to the trust report's RPO, and every transaction count, are the ones
    right before or after the freeze: before, the lag block kept the first look (6.0 next to an
    RPO of 9.0) and only the incomplete count was refreshed."""
    scenario = Scenario(canary_lag=(6.0, 9.0), changes_at="recheck")
    _, raw = cutback(monkeypatch, scenario, "apply", as_json=True, force=True)
    document = json.loads(raw)
    assert document["lag"]["canary_seconds"] == document["trust"]["rpo_seconds"] == 9.0

    # The ledger as read by the first look, the trust report, the look right before the freeze
    # and after it: two open transactions completed meanwhile.
    ledgers = iter([{"complete": 9, "open": 2, "incomplete": 0}] * 3 + [{"complete": 11, "open": 0, "incomplete": 0}])
    install(monkeypatch, Scenario())
    monkeypatch.setattr(cutback_cmd.ledger, "counts", lambda db: next(ledgers))
    out = io.StringIO()
    found = services()
    found.open_target = lambda cfg, admin=False: FakeDb(True)
    run_cutback(config(), found, config_label="t.yaml", out=out, as_json=True,  # type: ignore[arg-type]
                stdin=io.StringIO(), options=CutbackOptions(mode="apply"))
    assert json.loads(out.getvalue())["trust"]["transactions"] == {"complete": 11, "open": 0, "incomplete": 0,
                                                                   "untracked_records": 5}


# --------------------------------------------------------------------------- writes still arriving


def test_writes_still_arriving_refuse_the_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    """The rendered clean dry run with rows_1m=1204 said "would proceed": every check looked at the
    canary and the shards, and each commit after the freeze would have stayed in DSQL. --apply (and
    the terminal's rollback, test_rollback_terminal.py) refuses; the dry run's look is below."""
    code, raw = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), "apply", as_json=True)
    document = json.loads(raw)
    assert code == 1 and not document["would_apply"] and document["refused"]
    [(state, detail)] = checks(document, "writes")
    assert state == "fail" and detail.startswith("the application still writes to DSQL: last application change "
                                                 "applied at ")
    last = (STATUS_AT - timedelta(seconds=4)).isoformat()
    assert document["writes"] == {"last_change_at": last, "rows_1m": 1204, "status_updated_at": STATUS_AT.isoformat(),
                                  "window_seconds": 20, "canary_seconds": 1.8}
    assert document["trust"]["last_application_change_at"] == last
    _, text = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), "apply", verbose=True)
    assert "→ stop the application's writes to DSQL (getting started, Rolling back to Aurora) and check " \
           "again once it passes" in flat(text)
    # When it passes, under the text (D11), the screen's only: the JSON has no such key.
    assert "→ passes from about " in flat(text) and "passes from about" not in raw
    [rpo] = [line for line in text.splitlines() if line.startswith("  at risk")]
    assert rpo.startswith("  at risk         up to 1.2s of DSQL changes (canary lag); the last")
    # Stopped five minutes before run's last status: it passes, and the trust report still says when.
    code, raw = cutback(monkeypatch, Scenario(), as_json=True)
    assert code == 0 and checks(json.loads(raw), "writes")[0][0] == "ok"


def test_a_dry_run_while_the_application_writes_passes_with_a_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """D41, S44: a dry run rehearses while the application writes, so the writes check is a ``!``
    and the dry run passes (exit 0); --json marks the item ``"on_apply": "fail"``; --apply fails
    on the same writes."""
    s = Scenario(quiet=(4.0, 4.0))
    code, text = cutback(monkeypatch, s)
    assert code == 0 and s.dry_runs == 1
    assert text.splitlines()[:2] == ["dry run recorded: rollback would proceed (checks took 4s);",
                                     "nothing changed on the target"]
    assert "  ! writes  the application changed DSQL 16s ago: a rollback now would leave\n" \
           "            those changes in DSQL (--apply refuses while they arrive)\n" in text
    code, raw = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), as_json=True)
    document = json.loads(raw)
    assert code == 0 and document["would_apply"] and document["exit_code"] == 0
    [item] = [i for i in document["items"] if i["label"] == "writes"]
    assert (item["mark"], item["on_apply"]) == ("warn", "fail")
    [check] = [c for c in document["checks"] if c["label"] == "writes"]
    assert (check["state"], check["on_apply"]) == ("warn", "fail")
    # The other items carry no on_apply; nor does the passed writes check of a quiet application.
    assert [i for i in document["items"] if "on_apply" in i] == [item]
    _, quiet = cutback(monkeypatch, Scenario(), as_json=True)
    assert "on_apply" not in quiet
    code, raw = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), "apply", as_json=True)
    assert code == 1 and json.loads(raw)["refused"] and checks(json.loads(raw), "writes")[0][0] == "fail"
    assert "on_apply" not in raw


def test_writes_accepted_with_force_are_said_after_the_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    """DSQL half down and the application cannot be stopped: --force accepts the writes it saw."""
    code, text = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), "apply", force=True)
    assert code == 0
    # In the accepted section (finding F20), with what accepting it means.
    assert "accepted with --force (recorded with the rollback): ! writes the application still writes to DSQL" \
        in flat(text)
    assert "1,204 rows applied in the last minute (changes committed in DSQL after the freeze stay there)" \
        in flat(text)
    assert "stop the application's writes" not in text          # no remedy once the target is frozen
    _, verbose = cutback(monkeypatch, Scenario(quiet=(4.0, 4.0)), "apply", force=True, verbose=True)
    assert "last application change applied at" in flat(verbose.split("  at risk", 1)[1])


def test_writes_that_start_while_checking_refuse_even_with_force(monkeypatch: pytest.MonkeyPatch) -> None:
    """The look right before the freeze is the one that counts: --force accepted no writes."""
    for force in (True, False):
        code, raw = cutback(monkeypatch, writes_started(), "apply", as_json=True, force=force)
        document = json.loads(raw)
        assert code == 1 and document["refused"] and document["actions"] == []
        [(first, _), (now, detail)] = checks(document, "writes")
        assert (first, now) == ("ok", "fail")
        assert detail.startswith("now: the application still writes to DSQL")


# --------------------------------------------------------------------------- the target's identity (§3.2)


def test_another_cluster_refuses_even_with_force(monkeypatch: pytest.MonkeyPatch) -> None:
    """The members the first init recorded and the current ones share no instance: exit 2, and
    --force does not accept it."""
    code, text = cutback(monkeypatch, Scenario(target="other"))
    assert code == 2
    assert text.startswith("dry run recorded: rollback would refuse: target.host is not the cluster the\n"
                           "first init recorded (checks took 4s); nothing changed on the target\n"
                           "  ✗ target  not the cluster the first init recorded:")
    assert "[target_changed]" in text and "    dfr config target.host\n" in text
    assert "next: point target.host at the clone, then rehearse again:\n    dfr rollback --dry-run\n" in text
    assert "--force" not in text.split("next:", 1)[1]           # no --force to offer
    for force in (False, True):
        s = Scenario(target="other")
        code, raw = cutback(monkeypatch, s, "apply", as_json=True, force=force,
                            **({"reason": "DSQL incident"} if force else {}))
        document = json.loads(raw)
        assert code == 2 and document["refused"] and not document["would_apply"] and s.freezes == 0
        assert document["summary"] == ("rollback refused: target.host is not the cluster the first init recorded; "
                                       "nothing changed (checks took 4s)")
        assert document["next"] == {"note": "point target.host at the clone, then roll back again",
                                    "commands": [{"text": "dfr rollback", "where": "host"}]}


def test_a_target_the_server_cannot_name_fails_and_force_accepts_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unknown (a failover, or another cluster the server cannot tell apart): a failed check, with
    the command that shows where target.host points; --apply refuses without --force, and --force
    accepts it (the check is there to stop a rollback into the wrong database)."""
    code, text = cutback(monkeypatch, Scenario(target="unknown"))
    assert code == 1 and "  ✗ target  cannot tell whether this is the cluster" in text
    for force in (False, True):
        s = Scenario(target="unknown")
        code, _ = cutback(monkeypatch, s, "apply", force=force)
        assert (code, s.freezes) == ((0, 1) if force else (1, 0))
