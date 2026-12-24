# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""A frozen target is a mode (D95): after ``rollback --apply`` the target is the application's
database, and no command may change it for replication or send the operator to start run,
snapshot, verify or rehearse the rollback.

init on a frozen target is tested in ``test_init_frozen.py``.
"""

from __future__ import annotations

import io
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import admin_meta, status_cmd
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.meta.lease import LeaseState
from dsql_fallback_replicator.source.aws import KinesisStreamInfo
from dsql_fallback_replicator.source.retention import ShardProgress
from dsql_fallback_replicator.target.catalog import CatalogSnapshot, TriggerInfo
from dsql_fallback_replicator.target.triggers import SavedTrigger

from .test_cutback_output import FROZEN_AT, Scenario, completed, cutback, dsql_down, trigger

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


@dataclass
class Target:
    """What init finds. ``states`` are the lease as read one after the other: the first by the
    state store check, the next right before the trigger drop."""

    states: list[LeaseState] = field(default_factory=lambda: [lease()])
    triggers: tuple[TriggerInfo, ...] = (TriggerInfo("orders_audit", "AFTER", ("UPDATE",), definer="`app`@`%`"),)
    saved: list[SavedTrigger] = field(default_factory=list)          # saved by an earlier init, not restored
    consumed: bool = True                                            # replication has started
    sql: list[str] = field(default_factory=list)                    # every statement sent to the target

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


# --------------------------------------------------------------------------- every command's next step


# Commands that replicate or prepare replication: all refused on a frozen target, or worse.
_REPLICATING = re.compile(r"systemctl (?:re)?start|systemctl enable|run --dry-run|admin resync|`verify\b|\bverify --"
                          r"|--drill|(?<!More: dfr )rollback --dry-run"    # the dry run's own More line repeats it
                          r"|dlq replay|checkpoint reset|(?<!not )\bstart run\b|start replication")


def test_no_next_step_on_a_frozen_target_sends_the_operator_to_replicate(monkeypatch: pytest.MonkeyPatch) -> None:
    """status and a rollback re-run on a target frozen eight days ago, with run long gone, the
    data-loss horizon past and no drill for 40 days, and the first forced rollback --apply while
    DSQL is down. Before, status said "systemctl start", "admin resync --tables" and
    "cutback --drill"; the forced apply kept "systemctl start", "Start run" and "admin dlq replay"
    above "Do not start run again". (init's part is in test_init_frozen.py.)"""
    frozen = LeaseState(None, None, None, None, None, 60, 100, NOW - timedelta(days=8), "dba@i-0abc:1:2",
                        "dfr rollback --apply")
    progress = {"shard-0": ShardProgress("shard-0", (), "49", NOW - timedelta(days=9), None, False)}
    details = {"holds": [{"table": "app.orders", "pk": "[7]", "held_since": (NOW - timedelta(days=9)).isoformat(),
                          "constraint": None}], "dlq_by_table": [{"table": "app.orders", "count": 1}],
               "incomplete_tx": []}
    for applied in (NOW - timedelta(days=8), None):          # finished, or a step after the freeze failed
        inputs = status_cmd.Inputs(frozen, {"version": 1, "updated_at": (NOW - timedelta(days=8)).isoformat(),
                                            "retention": {"hours": 168}, "stream": {"status": "ACTIVE"}},
                                   None, progress, NOW - timedelta(days=60), NOW - timedelta(days=60), 2, 600.0, 1,
                                   {"incomplete": 1}, details=details, last_dry_run_at=NOW - timedelta(days=40),
                                   last_apply=(NOW - timedelta(days=8), applied))
        report = status_cmd.assemble(config(), inputs, config_label="dfr.yaml", now=NOW)
        assert report.assessment.codes == (("frozen",) if applied else ("cutback_unfinished", "frozen"))
        assert report.exit_code == 4
        for verbose in (False, True):
            text = status_cmd.render(report, verbose=verbose)
            assert _REPLICATING.findall(text) == [] and "loss in" not in text, text
            assert all(len(line) <= 76 for line in text.splitlines()), text

    def frozen_with_a_trigger() -> Scenario:
        return Scenario(frozen=True, saved=[trigger("orders_bi")])

    for scenario, mode, force in ((frozen_with_a_trigger, "apply", False), (frozen_with_a_trigger, "dry-run", False),
                                  (completed, "dry-run", False), (dsql_down, "apply", True)):
        for verbose in (False, True):
            code, text = cutback(monkeypatch, scenario(), mode, force=force, verbose=verbose)
            assert _REPLICATING.findall(text) == [], text
            # Done: the application's database now, and its endpoint (G10-06); run off at boot is
            # bare dfr's step (frozen_enabled), not the done screen's.
            assert "next: once it is ready, point the application at this writer endpoint:\n" in text \
                or mode == "dry-run"


def test_a_dead_letter_replay_on_a_frozen_target_is_refused_as_frozen(monkeypatch: pytest.MonkeyPatch) -> None:
    """After rollback re-created the MySQL triggers, admin dlq replay stopped at the trigger guard:
    "Run init to save and drop them ..., then start run again"."""
    from dsql_fallback_replicator.cli import side_writer
    from dsql_fallback_replicator.meta.lease import FrozenError
    from dsql_fallback_replicator.target.triggers import TriggerGuardError

    target = Target(states=[lease(frozen=True)])

    def guard(cfg: Any, db: Any, **_: Any) -> Any:
        raise TriggerGuardError("1 trigger(s) on replicated tables would fire for replicated changes",
                                action="Run init to save and drop them, then start run again.")

    monkeypatch.setattr(side_writer.schema, "require_current", lambda db: None)
    monkeypatch.setattr(side_writer.lease, "read_state", target.read_state)
    monkeypatch.setattr(side_writer, "load_catalogs", guard)
    services = SimpleNamespace(open_target=lambda cfg: FakeDb(target))
    with pytest.raises(FrozenError):
        with side_writer.side_writer(config(), services):  # type: ignore[arg-type]
            pass
    target.states = [lease()]
    with pytest.raises(TriggerGuardError):              # unfrozen: the guard, as before
        with side_writer.side_writer(config(), services):  # type: ignore[arg-type]
            pass


@pytest.mark.parametrize("frozen", [True, False])
def test_dead_letters_listed_on_a_frozen_target_are_not_sent_to_replay(monkeypatch: pytest.MonkeyPatch,
                                                                       frozen: bool) -> None:
    from dsql_fallback_replicator.cli import admin_dlq

    target = Target(states=[lease(frozen=frozen)])
    letter = admin_dlq.Letter(1, "shard-0", "49", "app.orders", '[7]', None, "{}", "IntegrityError", "1452",
                              "FK", 1, NOW, "pending", None)
    monkeypatch.setattr(admin_dlq.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_dlq.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_dlq, "letters", lambda db, **kw: [letter])
    monkeypatch.setattr(admin_dlq, "table_names", lambda cfg, db: admin_dlq.Names())
    out = io.StringIO()
    services = SimpleNamespace(open_target=lambda cfg: FakeDb(target))
    code = admin_dlq.run_list(config(), services, status="pending", table=None, limit=50,  # type: ignore[arg-type]
                              out=out)
    assert code == 0
    last = out.getvalue().splitlines()[-2:]
    if frozen:
        assert _REPLICATING.findall(out.getvalue()) == [], out.getvalue()
        assert last == ["next: [host] review them by hand; each record is in:", "    dfr admin dlq --json --raw"]
    else:
        assert last == ["next: [host] fix the cause, then replay them:", "    dfr admin dlq replay --id 1"]


@pytest.mark.parametrize("frozen", [True, False])
def test_a_mapping_refresh_on_a_frozen_target_does_not_suggest_a_snapshot(monkeypatch: pytest.MonkeyPatch,
                                                                         frozen: bool) -> None:
    from dsql_fallback_replicator.cli import admin_mapping
    from dsql_fallback_replicator.mapping.model import Classification, MappingSet, TableMapping

    target = Target(states=[lease(frozen=frozen)])
    empty = CatalogSnapshot(side="dsql", engine="aurora-dsql", taken_at=NOW, tables={})
    before = MappingSet("aurora-mysql", {}, NOW, NOW, NOW)
    after = MappingSet("aurora-mysql", {
        "app.new": TableMapping("app.new", "app.new", Classification.UNMAPPED_NEW),
        "app.orders": TableMapping("app.orders", "app.orders", Classification.OK)}, NOW, NOW, NOW)
    derived = iter([before, after])
    monkeypatch.setattr(admin_mapping, "_cached", lambda cfg, db: empty)
    monkeypatch.setattr(admin_mapping.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_mapping, "collect_dsql_catalog", lambda db, cid: empty)
    monkeypatch.setattr(admin_mapping, "load_catalog", lambda db, side: empty)
    monkeypatch.setattr(admin_mapping, "collect_target_catalog", lambda db, schemas: empty)
    monkeypatch.setattr(admin_mapping, "_derive", lambda cfg, dsql, target, excluded=(): next(derived))
    monkeypatch.setattr(admin_mapping, "diff_catalogs", lambda *a: [])
    monkeypatch.setattr(admin_mapping, "save_catalog", lambda db, c: None)
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target),
                               open_dsql=lambda cfg: FakeDb(target))
    out = io.StringIO()
    assert admin_mapping.run_refresh(config(), services, out=out) == 0  # type: ignore[arg-type]
    text = out.getvalue()
    # One next: unfrozen, the first table's first step (the 2026-12-18 skeleton); frozen, none.
    assert ("\nnext: [host] " in text) is not frozen and ("dfr admin resync" not in text or not frozen), text
    # Asked of run only while it may replicate: a frozen target takes no new mapping (D42).
    asked = [s for s in target.sql if "status_cache" in s and s.startswith("INSERT")]
    assert bool(asked) is not frozen
    if frozen:
        assert _REPLICATING.findall(text) == [], text
        # Nothing to run: a closing sentence, no next: (V2-10 a), no guide citation (2026-12-18).
        assert text.endswith("\n\nnothing to start while replication is frozen by rollback\n"), text
        assert "next:" not in text and "(runbook" not in text


# --------------------------------------------------------------------------- rollback on a frozen target


def test_a_finished_rollback_shows_who_and_why_and_a_second_apply_adds_no_row(monkeypatch: pytest.MonkeyPatch) -> None:
    """§3.11: the dry run reads the last apply from cutback_log; --apply again on a finished
    rollback changes nothing and writes no row; an unfinished one goes on."""
    code, text = cutback(monkeypatch, completed())
    assert code == 0
    from dsql_fallback_replicator.cli import output
    when = output.when(FROZEN_AT, FROZEN_AT + timedelta(minutes=5), ago=False)     # rollback's clock
    assert text.splitlines()[0] == f"nothing to do: the rollback finished at {when} by ssm-user"
    # Why, in the full rendering (the log); the way back to DSQL in --json's note (no citation on
    # the default screen).
    _, verbose = cutback(monkeypatch, completed(), verbose=True)
    assert "  reason  DSQL incident INC-1" in verbose.splitlines()
    _, raw = cutback(monkeypatch, completed(), as_json=True)
    assert "(runbook, Returning to DSQL after a rollback)" in json.loads(raw)["next"]["note"]
    s = completed()
    code, text = cutback(monkeypatch, s, "apply")
    assert (code, len(s.applies), s.freezes) == (0, 1, 0)
    assert text.startswith("nothing to do: the rollback already finished at ")
    s = Scenario(frozen=True, saved=[trigger("orders_bi")])                   # its apply did not finish
    code, text = cutback(monkeypatch, s, "apply")
    assert code == 0 and len(s.applies) == 2 and s.applies[-1][1] is not None
    assert text.startswith("done: db is the application's database now\n")
    _, preview = cutback(monkeypatch, Scenario(frozen=True, saved=[trigger("orders_bi")]), verbose=True)
    assert "left to do:\n  · restore trigger app.orders_bi on app.orders" in preview
    assert "  1. freeze replication" not in preview


# --------------------------------------------------------------------------- admin state drop


def drop(target: Target, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *,
         saved: Optional[list[SavedTrigger]] = None, **flags: bool) -> tuple[Optional[ReplicatorError], str]:
    """``admin state drop --yes`` with ``flags`` -> (the refusal or None, output)."""
    import tempfile

    # The drop marker (S12) goes in a state directory of its own for each drop, not the
    # operator's: under the test's tmp_path, which pytest removes.
    monkeypatch.setenv("DFR_STATE_DIR", tempfile.mkdtemp(prefix="dfr-state-", dir=tmp_path))
    monkeypatch.setattr(admin_meta.schema, "schema_version", lambda db: schema.latest_version())
    monkeypatch.setattr(admin_meta.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_meta.triggers, "saved", lambda db, pending_only=False: saved or [])
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target),
                               open_dsql=lambda cfg: FakeDb(target))     # no canary left on DSQL
    out = io.StringIO()
    try:
        code = admin_meta.run_drop(config(), services, yes=True, out=out,  # type: ignore[arg-type]
                                   **{"force": False, **flags})
        assert code == ExitCode.OK
    except ReplicatorError as err:
        return err, out.getvalue()
    return None, out.getvalue()


def test_meta_drop_on_a_frozen_target_says_what_goes_and_needs_drop_freeze(monkeypatch: pytest.MonkeyPatch,
                                                                            tmp_path: Path) -> None:
    """Dropping _dfr_meta removes the freeze record. With --yes alone it used to drop, the note
    printed once the drop was decided. Now the warning comes first and --drop-freeze is needed,
    in one step: not through unfreeze, which leaves a target that replicates again on
    `systemctl start` while its checkpoints and passed init are still there."""
    target = Target(states=[lease(frozen=True)])
    for force in (False, True):              # --force is about trigger definitions, not the freeze
        refused, text = drop(target, monkeypatch, tmp_path, force=force)
        assert refused is not None and refused.what == "`admin state drop` refused: replication is frozen by rollback"
        assert text == admin_meta.DROP_FROZEN_WARNING + "\n"
        assert refused.action == "if replication is never to run on this target again"
        assert [c.text for c in refused.commands] == ["dfr admin state drop --yes --drop-freeze"]
        assert "unfreeze" not in refused.action
    assert not [s for s in target.sql if s.startswith(("DROP", "UPDATE"))]

    from dsql_fallback_replicator import activity

    activity.kept_text()                                    # what the refusals kept
    refused, text = drop(target, monkeypatch, tmp_path, drop_freeze=True)
    assert refused is None and target.sql[-1] == "DROP DATABASE `_dfr_meta`"
    # Line 1 what it did (the 2026-12-18 skeleton); the canary's nothing-to-drop is the record's.
    assert text == admin_meta.DROP_FROZEN_WARNING + "\ndone: _dfr_meta dropped (with the freeze record)\n"
    kept = activity.kept_text()
    assert kept.startswith("done: _dfr_meta dropped (with the freeze record)\n")
    assert kept.endswith("\n_dfr_meta dropped (with the freeze record)\n") and "DSQL canary" in kept


def test_meta_drop_on_a_frozen_target_names_every_flag_it_needs(monkeypatch: pytest.MonkeyPatch,
                                                                 tmp_path: Path) -> None:
    """With rollback.restore_triggers: false the saved definitions stay pending after the rollback:
    one message names both flags (before, the freeze refusal came first and pointed to unfreeze,
    and the drop after it refused again for the triggers)."""
    target = Target(states=[lease(frozen=True)])
    saved = [SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)]
    refused, _ = drop(target, monkeypatch, tmp_path, saved=saved)
    assert refused is not None and refused.action == "if replication is never to run on this target again"
    assert [c.text for c in refused.commands] == ["dfr admin state drop --yes --drop-freeze --force"]
    assert refused.why is not None and refused.why.endswith(
        "; --force also drops 1 unrestored trigger definition for good")
    refused, _ = drop(target, monkeypatch, tmp_path, saved=saved, drop_freeze=True)
    assert refused is not None and refused.what.startswith("1 saved trigger definition was never restored")
    # Rolled back already: the drop command with every flag, no rollback --apply.
    assert refused.action == "to drop it for good"
    assert [c.text for c in refused.commands] == ["dfr admin state drop --yes --drop-freeze --force"]
    refused, text = drop(target, monkeypatch, tmp_path, saved=saved, drop_freeze=True, force=True)
    assert refused is None
    # Line 1 never wraps: past 76 cells it is the short form; what went with it is the record's.
    assert text.endswith("\ndone: _dfr_meta dropped\n")


def test_meta_drop_on_an_unfrozen_target_is_unchanged(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    target = Target(states=[lease()])
    refused, text = drop(target, monkeypatch, tmp_path)
    assert refused is None and target.sql[-1] == "DROP DATABASE `_dfr_meta`"
    assert text == "done: _dfr_meta dropped\n"


# --------------------------------------------------------------------------- admin checkpoint reset


@pytest.mark.parametrize("frozen", [True, False])
def test_checkpoint_reset_on_a_frozen_target_does_not_say_start_replication(monkeypatch: pytest.MonkeyPatch,
                                                                            frozen: bool) -> None:
    """It used to print a note that the target is frozen, then "next: start run" and, from the trim
    horizon, "rebuild the baseline after starting run: admin resync"."""
    from dsql_fallback_replicator.cli import admin_checkpoint

    target = Target(states=[lease(frozen=frozen)])
    monkeypatch.setattr(admin_checkpoint.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_checkpoint.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_checkpoint.stream_identity, "expected_identity", lambda cfg, info: "id")
    monkeypatch.setattr(admin_checkpoint.stream_identity, "read_identity", lambda db: "id")
    monkeypatch.setattr(admin_checkpoint.stream_identity, "mismatch_error", lambda a, b: None)
    monkeypatch.setattr(admin_checkpoint.checkpoint, "reset", lambda db, shard, position, at: None)
    monkeypatch.setattr(admin_checkpoint, "_db_now", lambda db: NOW)
    services = SimpleNamespace(
        kinesis=lambda cfg: SimpleNamespace(list_shards=lambda: [SimpleNamespace(shard_id="shard-0")]),
        aws=SimpleNamespace(kinesis_stream=lambda arn: KinesisStreamInfo(arn, "ACTIVE", NOW, 168)),
        open_target=lambda cfg, admin=False: FakeDb(target))
    out = io.StringIO()
    code = admin_checkpoint.run_reset(config(), services,  # type: ignore[arg-type]
                                      shards=["shard-0"], all_shards=False,
                                      to="trim-horizon", to_timestamp=None, yes=True,
                                      acknowledge_stream_replaced=False, out=out)
    assert code == ExitCode.OK
    text = out.getvalue()
    if frozen:
        assert _REPLICATING.findall(text) == [] and "snapshot" not in text and "resync" not in text, text
        # A closing sentence, no guide citation (the 2026-12-18 skeleton).
        assert text.splitlines() == ["done: 1 shard reset; it starts at the oldest record Kinesis holds", "",
                                     "nothing to start while replication is frozen by rollback"]
        assert "next:" not in text
    else:
        assert text.splitlines()[-2:] == ["next: [host] start replication:", "    dfr start"]
    # The reset is noted, with whether replication had started (init and the start judgement read it).
    assert any(s.startswith("INSERT INTO `_dfr_meta`.`status_cache`") for s in target.sql)
