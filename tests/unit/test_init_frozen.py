# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""init on a frozen target (D95): after ``rollback --apply`` the target is the application's
database, and init may not change it for replication or send the operator to start replication.

``init`` runs for real here: only what it reads and writes is replaced (AWS, the DSQL catalog,
``_dfr_meta``, the target catalog, the server facts, and the start judgement at the end, which
``test_startup_plan.py`` covers), so the trigger decision and the closing ``next:`` line are the
ones an operator sees. The statements sent to the target are recorded.
"""

from __future__ import annotations

import io
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import init_cmd
from dsql_fallback_replicator.cli.init_cmd import InitOptions, run_init
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.config.model import BaselineConfig
from dsql_fallback_replicator.errors import TargetUnavailable
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.init_record import InitRecord
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.startup import StartupItem, StartupPlan
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo
from dsql_fallback_replicator.target.catalog import CatalogSnapshot, ColumnInfo, TableInfo, TriggerInfo
from dsql_fallback_replicator.target.server import ServerFacts
from dsql_fallback_replicator.target.triggers import SavedTrigger

NOW = datetime.now(timezone.utc).replace(microsecond=0)
ARN = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr"
AUDIT = "CREATE DEFINER=`app`@`%` TRIGGER orders_audit AFTER UPDATE ON orders FOR EACH ROW INSERT INTO audit VALUES (1)"


def config(engine: str = "aurora-mysql", **cutback: Any) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1", "kinesis_stream_arn": ARN},
        "target": {"engine": engine, "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com", "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
        "rollback": cutback,
    })


def lease(*, frozen: bool = False, running: bool = False) -> LeaseState:
    return LeaseState("i-0abc:4123:1" if running else None, "i-0abc" if running else None,
                      NOW - timedelta(days=3) if running else None, NOW - timedelta(seconds=5) if running else None,
                      5.0 if running else None, 60, 100, NOW - timedelta(hours=2) if frozen else None,
                      "dba@i-0abc:1:2" if frozen else None, "DSQL incident 7" if frozen else None)


def columns(*spec: tuple[str, str]) -> tuple[ColumnInfo, ...]:
    return tuple(ColumnInfo(name, i + 1, kind, kind, name != "id") for i, (name, kind) in enumerate(spec))


@dataclass
class Target:
    """What init finds. ``states`` are the lease as read one after the other: the first by the
    state store check, the next right before the trigger drop."""

    states: list[LeaseState] = field(default_factory=lambda: [lease()])
    triggers: tuple[TriggerInfo, ...] = (TriggerInfo("orders_audit", "AFTER", ("UPDATE",), definer="`app`@`%`"),)
    saved: list[SavedTrigger] = field(default_factory=list)          # saved by an earlier init, not restored
    consumed: bool = True                                            # replication has started
    sql: list[str] = field(default_factory=list)                    # every statement sent to the target
    record: Optional[InitRecord] = None                              # INIT_KEY as init finds it
    reset: Optional[datetime] = None                                 # when admin checkpoint reset put shards back
    plan_items: tuple[StartupItem, ...] = ()                         # what the start judgement adds
    outcomes: list[dict[str, Any]] = field(default_factory=list)    # record_outcome's keywords
    plans: list[dict[str, Any]] = field(default_factory=list)       # startup_plan's calls
    identity: Any = None                                             # the target identity recorded before
    saved_identity: Any = None                                       # the one this init recorded

    def read_state(self, db: Any, **_: Any) -> LeaseState:
        return self.states.pop(0) if len(self.states) > 1 else self.states[0]

    @property
    def dropped(self) -> list[str]:
        return [s for s in self.sql if s.startswith("DROP TRIGGER")]


class FakeDb:
    description = "db.cluster-x (fake)"

    def __init__(self, target: Target) -> None:
        self.target = target
        self.dialect = SimpleNamespace(is_mysql=True, now="UTC_TIMESTAMP(6)", meta=lambda n: f"`_dfr_meta`.`{n}`",
                                       ident=lambda n: f"`{n}`")

    def fetchone(self, sql: str, params: Any = None) -> Any:
        self.target.sql.append(sql)
        if sql.startswith("SHOW CREATE TRIGGER"):
            return ("orders_audit", "STRICT_TRANS_TABLES", AUDIT)
        return ("dfr_run@%",) if "CURRENT_USER" in sql else None

    def fetchall(self, sql: str, params: Any = None) -> list[Any]:
        self.target.sql.append(sql)
        return []

    def execute(self, sql: str, params: Any = None) -> int:
        self.target.sql.append(sql)
        return 1

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


PASSED = InitRecord(NOW - timedelta(days=1), "0.1.0", None, {})
START_BEFORE = NOW + timedelta(days=6, hours=23, minutes=59)     # "in 6d 23h" through an hour-long run


def plan(cfg: ReplicatorConfig, target: Target, db: Any) -> StartupPlan:
    """The start judgement as the fixture's target has it: nothing blocks, unless ``plan_items``."""
    items = (StartupItem("ok", "no_sentinel", "restarts", "no restart stop"), *target.plan_items)
    running = target.states[-1].held
    started = target.consumed
    return StartupPlan(items=items, cfg=cfg, catalogs=None, shards=(), started=started,
                       running="i-0abc (pid 4123)" if running else None, frozen=False,
                       reads_from=None if started else "cutover_at 2026-12-01 04:59 UTC (baseline.start: "
                       "at-timestamp)", start_before=None if started else START_BEFORE,
                       tables={"ok": 1, "warnings": 0, "infeasible": 0, "excluded": 0, "unmapped_new": 0},
                       retention_hours=168)


def harness(monkeypatch: pytest.MonkeyPatch) -> Callable[..., tuple[int, str]]:
    """``init(target, **options)`` -> (exit code, output): the ``init`` fixture, for other test files to
    make a fixture of their own from."""
    def run(target: Target, cfg: Optional[ReplicatorConfig] = None, *, binlog: str = "OFF",
            open_target: Optional[Callable[..., Any]] = None, verbose: bool = False, label: str = "dfr.yaml",
            as_json: bool = False, account: Any = None, dsql_down: bool = False, progress: Any = None,
            order: Optional[list[str]] = None, patch_server: bool = True, patch_plan: bool = True,
            gate: Any = None, expect: Optional[str] = None, patches: tuple[tuple[Any, str, Any], ...] = (),
            **options: Any) -> tuple[int, str]:
        """``account``: what the replicator's account is (the AccountFacts read_account gives);
        ``dsql_down``: DSQL does not answer; ``order``: gets "dsql catalog" and "counted" as init
        reads them; ``patch_server`` and ``patch_plan`` False: the test replaced read_server or
        startup_plan itself; ``gate`` and ``expect``: run_init's (S3, S33); ``patches``: (owner,
        name, fake) set over the harness's own."""
        dsql_catalog = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={
            "app.orders": TableInfo("app", "orders", columns(("id", "int8"), ("qty", "int4")), ("id",))})
        target_catalog = CatalogSnapshot(side="target", engine="aurora-mysql", taken_at=NOW, tables={
            "app.orders": TableInfo("app", "orders", columns(("id", "bigint"), ("qty", "int")), ("id",),
                                    triggers=target.triggers)})
        def startup(cfg: ReplicatorConfig, services: Any, db: Any, **kwargs: Any) -> StartupPlan:
            target.plans.append({"db": db, **kwargs})
            return plan(cfg, target, db)

        seen = order if order is not None else []

        def collect(db: Any, cid: str) -> CatalogSnapshot:
            seen.append("dsql catalog")
            return dsql_catalog

        def counted(dsql: Any, table: Any) -> int:
            seen.append("counted")
            return 10

        def save_identity(db: Any, cfg: ReplicatorConfig, server: Any) -> Any:
            target.saved_identity = (cfg.target.host, server)
            return target.saved_identity

        fakes: list[tuple[Any, str, Any]] = [
            (init_cmd.canary, "ensure_table", lambda db, s: False),
            (init_cmd.canary, "table_ready", lambda db, s: True),
            (init_cmd, "collect_dsql_catalog", collect),
            (init_cmd, "apply_session", lambda db, s: None),
            (init_cmd.target_identity, "load", lambda db: target.identity),
            (init_cmd.target_identity, "save", save_identity),
            (init_cmd.schema, "schema_version", lambda db: schema.latest_version()),
            (init_cmd.lease, "read_state", target.read_state),
            (init_cmd.init_record, "replication_started", lambda db: target.consumed),
            (init_cmd.init_record, "reset_at", lambda db: target.reset),
            (init_cmd.init_record, "read", lambda db: target.record),
            (init_cmd.init_record, "record_outcome", lambda db, **kw: target.outcomes.append(kw)),
            (init_cmd.stream_identity, "expected_identity", lambda cfg, k: "id"),
            (init_cmd.stream_identity, "read_identity", lambda db: "id"),
            (init_cmd.stream_identity, "mismatch_error", lambda a, b: None),
            (init_cmd, "load_catalog", lambda db, side: dsql_catalog if side == "dsql" else target_catalog),
            (init_cmd, "save_catalog", lambda db, c: None),
            (init_cmd, "collect_target_catalog", lambda db, schemas: target_catalog),
            (init_cmd, "estimated_rows", lambda db, t: 10),
            (init_cmd, "meta_tables", lambda db: []),
            (init_cmd, "missing_privileges", lambda db, t: []),
            (init_cmd.triggers, "saved", lambda db, pending_only=False: target.saved),
            (init_cmd, "count_rows", counted),
            (init_cmd.target_rows, "count", lambda db, mapping: 10),
            (init_cmd, "put_status", lambda db, k, v: None),
        ]
        if patch_server:
            fakes.append((init_cmd, "read_server", lambda db: ServerFacts(
                "aurora-mysql", "8.0.39", (8, 0, 39), "3.08.0", (), binlog, False, 64 << 20, 0)))
        if patch_plan:
            fakes.append((init_cmd, "startup_plan", startup))
        if account is not None:
            fakes.append((init_cmd, "read_account", lambda db: account))
        for owner, name, fake in (*fakes, *patches):
            monkeypatch.setattr(owner, name, fake)

        def open_dsql(cfg: ReplicatorConfig) -> Any:
            if dsql_down:
                raise TargetUnavailable("cannot connect to Aurora DSQL", why="timeout")
            return FakeDb(target)

        services = SimpleNamespace(
            aws=SimpleNamespace(
                kinesis_stream=lambda arn: KinesisStreamInfo(arn, "ACTIVE", NOW - timedelta(days=10), 168, 10240, 4, 0,
                                                             "KMS"),
                cdc_stream=lambda c, s: CdcStreamInfo(c, s, "ACTIVE", None, ARN, NOW - timedelta(days=10)),
                cdc_streams=lambda c: [CdcStreamInfo(c, "str-1", "ACTIVE", None, ARN, NOW - timedelta(days=10))]),
            open_dsql=open_dsql, open_target=open_target or (lambda cfg, admin=False: FakeDb(target)))
        out = io.StringIO()
        cfg = cfg or config()
        if cfg.baseline == BaselineConfig():        # as dfr setup clone writes it: a declared baseline needs both
            cfg = cfg.model_copy(update={"baseline": BaselineConfig(start="at-timestamp",
                                                                    cutover_at=NOW - timedelta(hours=1))})
        extra = {"gate": gate} if gate is not None else {}
        code = run_init(cfg, services, config_label=label, out=out,  # type: ignore[arg-type]
                        options=InitOptions(**options), verbose=verbose, as_json=as_json, progress=progress,
                        expect=expect, **extra)
        return code, out.getvalue()

    return run


@pytest.fixture
def init(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """``init(target, **options)`` -> (exit code, output)."""
    yield harness(monkeypatch)


def lines(text: str) -> list[str]:
    """The lines with runs of spaces made one: the checklist pads labels to the longest."""
    return [" ".join(line.split()) for line in text.splitlines()]


def next_lines(text: str) -> list[str]:
    """The next: block, without the More line and the blank line before it (V2-11)."""
    lines = [line for line in text.splitlines() if not line.startswith("More: ")]
    start = next(i for i, line in enumerate(lines) if line.startswith("next: "))
    block = lines[start:]
    while block and not block[-1]:
        block.pop()
    return block


def closing_lines(text: str) -> list[str]:
    """The screen's last section, without the More line: a frozen init's closing sentence, which
    takes next:'s place when there is nothing to run (V2-10 a)."""
    lines = [line for line in text.splitlines() if not line.startswith("More: ")]
    while lines and not lines[-1]:
        lines.pop()
    return lines[len(lines) - lines[::-1].index(""):] if "" in lines else lines


# Nothing to run: a closing sentence and no next: (V2-10 a); the JSON keeps next.note.
FROZEN_CLOSING = ["the target belongs to the application now", "(runbook, Returning to DSQL after a rollback)"]
FROZEN_VERDICT = "init: replication would not start: it is frozen by rollback"


# --------------------------------------------------------------------------- init


def test_init_on_a_frozen_target_leaves_the_application_triggers_in_place(init: Any) -> None:
    """After rollback --apply re-created orders_audit, init used to save and drop it again: the
    application then wrote without its audit trigger, and init ended with "start replication"."""
    target = Target(states=[lease(frozen=True)])
    code, text = init(target, verbose=True)
    assert code == ExitCode.OK, text
    assert target.dropped == []
    # X15 (the 2026-12-07 output review): real plurals, the verb agreeing.
    assert ("· triggers replication is frozen: 1 trigger on replicated tables is the application's and stays "
            "in place") in " ".join(lines(text))
    assert "saved and dropped" not in text
    assert text.splitlines()[1] == FROZEN_VERDICT
    assert closing_lines(text) == FROZEN_CLOSING and "next:" not in text
    assert target.plans == []                          # the start judgement is not asked on a frozen target


def test_init_sees_a_freeze_that_came_while_it_ran(init: Any) -> None:
    """rollback --apply froze the target and re-created the triggers after init read the lease:
    the lease is read again right before the drop."""
    target = Target(states=[lease(), lease(frozen=True)])
    code, text = init(target, verbose=True)
    assert code == ExitCode.OK and target.dropped == [], text
    assert "is the application's and stays in place" in " ".join(lines(text))
    assert closing_lines(text) == FROZEN_CLOSING and "next:" not in text


def test_init_on_an_unfrozen_target_still_drops_the_triggers(init: Any) -> None:
    target = Target()
    code, text = init(target, verbose=True)
    assert code == ExitCode.OK, text
    assert target.dropped == ["DROP TRIGGER IF EXISTS `app`.`orders_audit`"]
    assert "saved and dropped 1 trigger; rollback --apply creates it again" in " ".join(lines(text))


@pytest.mark.parametrize("restore", [True, False])
def test_init_on_a_frozen_target_warns_of_saved_triggers_the_application_lacks(init: Any, restore: bool) -> None:
    """A saved trigger that is not on the target any more: the application writes without it."""
    target = Target(states=[lease(frozen=True)], triggers=(),
                    saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)])
    code, text = init(target, config(restore_triggers=restore))
    assert code == ExitCode.OK and target.dropped == [], text
    assert "! triggers 1 saved trigger is not on the target: the application writes without it: " \
        "app.orders_audit" in " ".join(lines(text))
    assert "    dfr rollback\n" in text                     # in a terminal it offers to finish it (D36)
    joined = " ".join(lines(text))
    assert ("re-creates them" in joined) is restore and ("create them as their definer" in joined) is not restore
    # A DBA created it by hand (restore_triggers: false keeps it pending): nothing is missing.
    present = Target(states=[lease(frozen=True)], saved=target.saved)
    assert "are not on the target" not in init(present, config(restore_triggers=False))[1]


@pytest.mark.parametrize(("target", "expected"), [
    (Target(states=[lease(running=True)], triggers=()), ["next: [host] see how it is doing:",
                                                         "    dfr status"]),
    (Target(triggers=(), consumed=False), ["next: [host] start replication before {deadline} (in 6d 23h); it",
                                           "tries the conversion first:", "    dfr start"]),
    (Target(triggers=()), ["next: [host] start replication:", "    dfr start"]),
], ids=["running", "not started", "started, stopped since"])
def test_the_next_line_follows_what_init_found(init: Any, target: Target, expected: list[str]) -> None:
    """The commands to run, each on a line of its own, through the wrapper (D108). Before, every
    passing init said "start replication: dsql-fallback-replicator CONFIG run", also with replication
    already on. Before the first start the note has the time by which replication must start (D34)."""
    code, text = init(target, forward_cdc_stopped=True)
    assert code == ExitCode.OK, text
    deadline = f"{START_BEFORE:%Y-%m-%d %H:%M} UTC"
    assert next_lines(text) == [line.replace("{deadline}", deadline) for line in expected]


def test_the_first_init_asks_in_a_terminal_instead_of_failing(init: Any) -> None:
    """Without --confirm-migration-complete the first init failed and named the option; a person at
    a terminal is asked instead, and only "y" or "yes" goes on. The question names the target."""
    asked: list[bool] = []
    targets: list[str] = []

    def answer(reply: bool) -> Callable[[str], bool]:
        return lambda target: targets.append(target) or asked.append(reply) or reply

    code, text = init(Target(triggers=(), consumed=False), ask_migration_complete=answer(True), verbose=True)
    assert code == ExitCode.OK and asked == [True], text
    assert targets == ["db.cluster-x.ap-northeast-2.rds.amazonaws.com"]
    assert "✓ migration complete (confirmed)" in lines(text)
    code, text = init(Target(triggers=(), consumed=False), ask_migration_complete=answer(False))
    assert code == ExitCode.RUNTIME_ERROR
    assert "✗ migration not confirmed complete" in lines(text)      # the [code] is --verbose's
    code, text = init(Target(triggers=(), consumed=False), forward_cdc_stopped=True,
                      ask_migration_complete=answer(True), verbose=True)
    assert code == ExitCode.OK and asked == [True, False], text      # the option: not asked
    assert "✓ migration complete (--confirm-migration-complete)" in lines(text)


def test_failed_items_come_first_unless_the_target_is_frozen(init: Any) -> None:
    target = Target(triggers=(), consumed=False)
    code, text = init(target)                                       # the first init needs --confirm-migration-complete
    assert code == ExitCode.RUNTIME_ERROR
    assert text.splitlines()[1] == "init failed: 1 item blocks it"
    assert next_lines(text) == ["next: [host] fix the item above, then run init again:",
                                "    dfr init"]           # in a terminal it asks whether the migration finished
    # On a frozen target an item about replicating from DSQL needs no fix: before, init said to fix
    # it and re-run, while the runbook says to stop there (DSQL is often down after a rollback).
    code, text = init(Target(states=[lease(frozen=True)], triggers=(), consumed=False))
    assert code == ExitCode.RUNTIME_ERROR
    assert text.splitlines()[1] == FROZEN_VERDICT
    assert closing_lines(text) == [
        "the failed items above are about replicating from DSQL and need no fix while",
        "frozen (runbook, Returning to DSQL after a rollback)"]
    assert "next:" not in text


SAVED = [SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)]


@pytest.mark.parametrize(("triggers", "fails"), [
    ((TriggerInfo("orders_audit", "AFTER", ("UPDATE",), definer="`app`@`%`"),), False),   # restored: present
    ((), True),                                                                         # missing: rollback re-creates it
], ids=["present", "missing"])
def test_on_a_frozen_target_the_binlog_rule_is_only_for_triggers_cutback_must_create(
        init: Any, triggers: tuple[TriggerInfo, ...], fails: bool) -> None:
    """Binlog on and log_bin_trust_function_creators 0. Triggers rollback re-created exist; only a
    saved trigger the target lacks needs rollback to create it again. (This changes an exit code:
    before, a frozen target with its triggers back failed init on the binlog item.)"""
    target = Target(states=[lease(frozen=True)], triggers=triggers, saved=SAVED)
    code, text = init(target, binlog="ROW")
    assert ("rollback cannot re-create the saved triggers" in text) is fails and target.dropped == [], text
    assert code == (ExitCode.RUNTIME_ERROR if fails else ExitCode.OK)
    if fails:
        assert next_lines(text) == ["next: [host] fix the item above, then run init again:", "    dfr init"]


def test_on_a_frozen_postgresql_target_triggers_that_fire_for_replicated_changes_are_not_warned(
        monkeypatch: pytest.MonkeyPatch) -> None:
    """ENABLE ALWAYS triggers fire for replicated changes; nothing is replicated any more."""
    always = SimpleNamespace(name="app.orders_audit")
    monkeypatch.setattr(init_cmd.triggers, "mapped", lambda mappings, target: [always])
    monkeypatch.setattr(init_cmd.triggers, "firing_under_replica", lambda found: found)
    cfg = config("aurora-postgresql")
    for frozen in (False, True):
        checks = init_cmd.Checklist()
        init_cmd._check_triggers(cfg, FakeDb(Target()), None, None, checks, init_cmd._Pending(),  # type: ignore[arg-type]
                                 frozen=frozen)
        assert [c.label for c in checks.items if c.state == "warn"] == ([] if frozen else ["triggers"])


# --------------------------------------------------------------------------- every command's next step


# Commands that replicate or prepare replication: all refused on a frozen target, or worse.
_REPLICATING = re.compile(r"systemctl (?:re)?start|systemctl enable|run --dry-run|admin resync|`verify\b|\bverify --"
                          r"|rollback --dry-run"
                          r"|dlq replay|checkpoint reset|(?<!not )\bstart run\b|start replication")


def test_no_next_step_of_init_on_a_frozen_target_sends_the_operator_to_replicate(init: Any) -> None:
    """init on a target frozen by rollback. Before, init said "start replication". (status's and
    rollback's parts are in test_frozen_target.py.)"""
    _, text = init(Target(states=[lease(frozen=True)]))
    assert _REPLICATING.findall(text) == [], text
