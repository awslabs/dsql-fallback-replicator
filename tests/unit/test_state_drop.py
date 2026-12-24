# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin state drop`` takes the DSQL canary with ``_dfr_meta`` (runbook m).

Taking the fallback down used to need hand-written DSQL SQL after the instance-role policy was
gone, so ``dfr shell dsql`` could no longer connect. Now the drop removes the canary table and
its schema over the replicator's own connection when its role is admin, and prints the
statements for the DSQL admin role otherwise. Without --yes it shows what would go and the one
command with every flag (a terminal asks for yes, test_admin_prompts.py); run again, it drops only
what is left.
"""

from __future__ import annotations

import io
import re
import shlex
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import admin_meta, output
from dsql_fallback_replicator.cli.main import build_parser
from dsql_fallback_replicator.cli.output import format_error
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import schema
from dsql_fallback_replicator.target.triggers import SavedTrigger

from .runnable_checks import rendered_problems
from .test_frozen_target import ARN, AUDIT, NOW, FakeDb, Target, lease


def config(role: str = "admin", canary_schema: str = "dfr") -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": "abc", "cdc_stream_id": "str-1", "kinesis_stream_arn": ARN,
                   "database_role": role, "canary_schema": canary_schema},
        "target": {"engine": "aurora-mysql", "host": "db.cluster-x.ap-northeast-2.rds.amazonaws.com",
                   "database": "app",
                   "credentials": {"secret_arn": "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr"}},
    })


@dataclass
class Dsql:
    """The DSQL side: schemas and their tables, as information_schema shows them."""

    schemas: dict[str, set[str]] = field(default_factory=lambda: {"dfr": {"_dfr_canary"}, "public": set()})
    # The canary row as each read finds it, (seq, seconds since written_at); the last one stays.
    # By default written an hour ago: nothing writes it any more.
    readings: list[tuple[int, float]] = field(default_factory=lambda: [(7, 3600.0)])
    reads: int = 0
    down: Optional[str] = None
    fail_on: Optional[str] = None
    sql: list[str] = field(default_factory=list)
    closed: int = 0

    def connect(self, cfg: Any) -> "DsqlConn":
        if self.down:
            raise ReplicatorError("cannot connect to Aurora DSQL abc.dsql.ap-northeast-2.on.aws as admin",
                                  why=self.down)
        return DsqlConn(self)


class DsqlConn:
    def __init__(self, dsql: Dsql) -> None:
        self.dsql = dsql

    def fetchall(self, sql: str, params: Any = ()) -> list[tuple[Any, ...]]:
        assert sql.startswith("SELECT table_name FROM information_schema.tables"), sql
        return [(t,) for t in sorted(self.dsql.schemas.get(params[0], set()))]

    def fetchone(self, sql: str, params: Any = ()) -> Optional[tuple[Any, ...]]:
        if sql.startswith("SELECT seq, written_at, now() FROM "):
            if self.dsql.fail_on and sql.startswith(self.dsql.fail_on):
                raise RuntimeError("could not serialize access due to concurrent update")
            name, table = sql.split()[5].split(".")
            if table not in self.dsql.schemas.get(name, set()):
                raise RuntimeError(f'relation "{name}.{table}" does not exist')
            seq, age = self.dsql.readings[min(self.dsql.reads, len(self.dsql.readings) - 1)]
            self.dsql.reads += 1
            return seq, NOW - timedelta(seconds=age), NOW
        assert "information_schema.schemata" in sql, sql
        return (1,) if params[0] in self.dsql.schemas else None

    def execute(self, sql: str, params: Any = ()) -> int:
        self.dsql.sql.append(sql)
        if self.dsql.fail_on and sql.startswith(self.dsql.fail_on):
            raise RuntimeError("permission denied for schema dfr")
        words = sql.split()
        if words[:2] == ["DROP", "TABLE"]:
            name, table = words[2].split(".")
            self.dsql.schemas[name].discard(table)
        elif words[:2] == ["DROP", "SCHEMA"]:
            assert not self.dsql.schemas[words[2]], "DROP SCHEMA on a schema with tables"
            del self.dsql.schemas[words[2]]
        else:
            raise AssertionError(sql)
        return 0

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        self.dsql.closed += 1


@dataclass
class Meta:
    """_dfr_meta on the target, as the drop reads it."""

    exists: bool = True
    frozen: bool = False
    running: bool = False
    saved: list[SavedTrigger] = field(default_factory=list)


def _drop(monkeypatch: pytest.MonkeyPatch, meta: Meta, dsql: Dsql, cfg: Optional[ReplicatorConfig] = None, *,
          out: Optional[io.StringIO] = None, stdin: Optional[io.StringIO] = None,
          states: Optional[list[Any]] = None, state_dir: Path, aws: Any = None,
          **flags: bool) -> tuple[Any, str, list[str]]:
    """``admin state drop`` on ``meta`` and ``dsql`` -> (exit code or the refusal, output, target
    statements). ``out`` and ``stdin``: a pipe unless a test gives a terminal. ``states``: the
    lease as read one after the other (default: as ``meta`` says, every time). ``state_dir``: the
    services' state directory, where the drop marker goes (S12). ``aws``: what AWS says of the
    DSQL cluster (``cluster_exists``), asked when DSQL does not answer."""
    target = Target(states=list(states) if states else [lease(frozen=meta.frozen, running=meta.running)])
    monkeypatch.setattr(admin_meta.schema, "schema_version",
                        lambda db: schema.latest_version() if meta.exists else 0)
    monkeypatch.setattr(admin_meta.lease, "read_state", target.read_state)
    monkeypatch.setattr(admin_meta.triggers, "saved", lambda db, pending_only=False: list(meta.saved))
    monkeypatch.setattr(admin_meta.dlq, "pending_count", lambda db: 2)
    monkeypatch.setattr(admin_meta.hold, "count", lambda db: (0, None))
    monkeypatch.setattr(admin_meta.ledger, "counts", lambda db: {"incomplete": 0})
    monkeypatch.setattr(admin_meta.checkpoint, "load_progress", lambda db: {"s1": None, "s2": None, "s3": None})
    clock = [0.0]                       # the watch of the canary row waits on this clock only
    monkeypatch.setattr(admin_meta, "_clock", lambda: clock[0])
    monkeypatch.setattr(admin_meta, "_sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))

    def drop_meta(db: Any) -> None:
        meta.exists = False

    fake = FakeDb(target)
    executed = fake.execute

    def execute(sql: str, params: Any = None) -> int:
        if sql.startswith("DROP DATABASE"):
            drop_meta(fake)
        return executed(sql, params)

    fake.execute = execute  # type: ignore[method-assign]
    services = SimpleNamespace(open_target=lambda cfg, admin=False: fake, open_dsql=dsql.connect, state_dir=state_dir,
                               **({} if aws is None else {"aws": aws}))
    out = io.StringIO() if out is None else out
    options = {"yes": True, "force": False, **flags}
    try:
        code: Any = admin_meta.run_drop(cfg or config(), services, out=out,  # type: ignore[arg-type]
                                        stdin=io.StringIO("") if stdin is None else stdin, **options)
    except ReplicatorError as err:
        code = err
    return code, out.getvalue(), [s for s in target.sql if s.startswith("DROP")]


@pytest.fixture
def drop(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    """``drop(meta, dsql, cfg, **flags)`` -> (exit code or the refusal, output, target statements);
    the drop marker goes in ``tmp_path``."""
    def run(meta: Meta, dsql: Dsql, cfg: Optional[ReplicatorConfig] = None, aws: Any = None,
            **flags: bool) -> tuple[Any, str, list[str]]:
        return _drop(monkeypatch, meta, dsql, cfg, state_dir=tmp_path, aws=aws, **flags)
    return run


def parses(command: str) -> Any:
    words = shlex.split(command.strip())
    assert words[0] == "dfr", command
    return build_parser().parse_args(words[1:])


def test_as_admin_the_canary_goes_with_meta_and_a_second_run_finds_nothing(drop: Any) -> None:
    dsql = Dsql()
    meta = Meta()
    code, text, statements = drop(meta, dsql)
    assert code == ExitCode.OK, text
    assert dsql.sql == ["DROP TABLE dfr._dfr_canary", "DROP SCHEMA dfr"]      # one DDL per transaction
    assert dsql.schemas == {"public": set()} and dsql.closed == 1
    assert statements == ["DROP DATABASE `_dfr_meta`"]
    # Line 1 says what went (the 2026-12-18 skeleton); each thing, one line as the teardown's
    # steps say them (finding X13 of the 2026-12-07 output review), is the record's.
    assert text == "done: _dfr_meta and the DSQL canary dropped\n"
    assert admin_meta.drop_record_lines(admin_meta.Dropped(meta=True, canary="dropped",
                                                           names="table dfr._dfr_canary and schema dfr")) == [
        "the DSQL canary dropped (table dfr._dfr_canary and schema dfr)", "_dfr_meta dropped"]

    code, text, statements = drop(meta, dsql)
    assert code == ExitCode.OK and statements == [] and len(dsql.sql) == 2
    assert text == "nothing to do: _dfr_meta does not exist and no DSQL canary is left\n"
    # Without --yes as well: there is nothing to confirm.
    code, text, _ = drop(meta, dsql, yes=False)
    assert code == ExitCode.OK and text.startswith("nothing to do: ")


def test_a_dedicated_role_prints_the_statements_for_the_admin_role(drop: Any) -> None:
    dsql = Dsql()
    code, text, statements = drop(Meta(), dsql, config(role="dfr_replicator"))
    assert code == ExitCode.OK and dsql.sql == [] and statements == ["DROP DATABASE `_dfr_meta`"]
    # The statements are the one next: (the 2026-12-18 skeleton), for the DSQL admin role: a block
    # to copy, one statement a line.
    assert text == ("done: _dfr_meta dropped\n"
                    "\n"
                    "next: [admin shell] as admin in DSQL, run each statement on its own:\n"
                    f"{output.copy_marker(2, indent=2)}\n"
                    "    DROP TABLE dfr._dfr_canary;\n"
                    "    DROP SCHEMA dfr;\n"
                    f"{output.copy_marker(None, indent=2)}\n")
    # The admin ran the first one only: the rerun names what is left.
    dsql.schemas["dfr"].clear()
    code, text, _ = drop(Meta(exists=False), dsql, config(role="dfr_replicator"))
    assert code == ExitCode.OK and "    DROP SCHEMA dfr;\n" in text and "DROP TABLE" not in text
    assert text.startswith("nothing to do: the DSQL canary is left to the DSQL admin role\n")


def test_a_schema_with_other_tables_and_public_are_kept(drop: Any) -> None:
    dsql = Dsql(schemas={"dfr": {"_dfr_canary", "notes"}})
    code, text, _ = drop(Meta(), dsql)
    assert code == ExitCode.OK and dsql.sql == ["DROP TABLE dfr._dfr_canary"]
    assert dsql.schemas == {"dfr": {"notes"}}
    assert text == "done: _dfr_meta and the DSQL canary dropped\n"
    assert admin_meta.drop_record_lines(admin_meta.Dropped(meta=True, canary="dropped", names="table dfr._dfr_canary")
                                        )[0] == "the DSQL canary dropped (table dfr._dfr_canary)"
    dsql = Dsql(schemas={"public": {"_dfr_canary"}})
    code, _, _ = drop(Meta(), dsql, config(canary_schema="public"))
    assert code == ExitCode.OK and dsql.sql == ["DROP TABLE public._dfr_canary"] and "public" in dsql.schemas


def test_without_yes_it_previews_what_goes_and_the_command_with_every_flag(drop: Any) -> None:
    """Without a terminal, a preview (D14): what goes, dry run, and the one command with every
    flag it needs; exit 2, as every write that only previewed (S5's 0 removed: the benchmark
    review of 2026-12-09, rank 10)."""
    dsql = Dsql()
    meta = Meta(frozen=True, saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)])
    code, text, statements = drop(meta, dsql, yes=False)
    assert code == ExitCode.CONFIG_ERROR and statements == [] and dsql.sql == [] and meta.exists
    assert text == (admin_meta.DROP_FROZEN_WARNING + "\n"
                    "dry run: nothing changed (no terminal to ask in)\n"
                    "admin state drop would drop _dfr_meta and the DSQL canary\n"
                    "  _dfr_meta on the target: the position of 3 shards, every watermark, the\n"
                    "    catalogs, the verification record and the rollback log (applies, dry\n"
                    "    runs, unfreezes): 0 entries\n"
                    "  lost for good: 2 pending dead letters, 0 held records, 0 incomplete\n"
                    "    transactions: changes the target never got, kept nowhere else\n"
                    "  1 unrestored trigger definition: app.orders_audit\n"     # not "kept nowhere else" (P-27)
                    "  the freeze record (see the warning above)\n"
                    "  the DSQL canary: table dfr._dfr_canary and schema dfr (over the\n"
                    "    replicator's connection, as admin)\n"
                    "  then the drop is recorded in state-dropped.json (the start of replication\n"
                    "    reads it)\n"
                    "\n"
                    "next: [host] drop all of it:\n"         # the offer alone: a dry run (G06)
                    "    dfr admin state drop --yes --drop-freeze --force\n")
    assert rendered_problems(text, strict_width=True) == []
    # S45: the rollback log holds the applies, the dry runs and the unfreezes.
    assert "the rollback log (applies, dry runs, unfreezes)" in " ".join(text.split())
    assert "drill" not in text
    args = parses(text.splitlines()[-1])
    assert args.yes and args.drop_freeze and args.force
    # Then the command as printed drops everything.
    code, _, statements = drop(meta, dsql, drop_freeze=True, force=True)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"] and "dfr" not in dsql.schemas


def test_the_teardown_s_force_drops_only_the_number_it_said(drop: Any) -> None:
    """The teardown's drop child passes the number its question said (``counted``, re-test P-27):
    another number pending, one saved or restored since it counted, refuses as without --force,
    with nothing dropped; the number said drops them with _dfr_meta."""
    meta = Meta(saved=[SavedTrigger(f"app.t{n}", "app.orders", AUDIT, "", NOW, None) for n in (1, 2)])
    for said in (1, 3):
        code, _, statements = drop(meta, Dsql(), force=True, counted=said)
        assert isinstance(code, admin_meta.PendingTriggers) and code.names == ("app.t1", "app.t2"), said
        assert statements == [] and meta.exists
    code, _, statements = drop(meta, Dsql(), force=True, counted=2)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"]


def test_the_preview_of_a_canary_alone(drop: Any) -> None:
    code, text, _ = drop(Meta(exists=False), Dsql(), config(role="dfr_replicator"), yes=False)
    assert code == ExitCode.CONFIG_ERROR
    # With a dedicated role the drop prints the canary's statements: the verdict says so.
    assert text == ("dry run: nothing changed (no terminal to ask in)\n"
                    "admin state drop would print the statements that drop the DSQL canary\n"
                    "  nothing on the target: _dfr_meta does not exist\n"
                    "  the DSQL canary: table dfr._dfr_canary and schema dfr\n"
                    "    (source.database_role is dfr_replicator: the statements for the DSQL\n"
                    "    admin role are printed)\n"
                    "\n"
                    "next: [host] print them:\n"
                    "    dfr admin state drop --yes\n")
    # Nothing on the target is dropped: no drop marker either.
    assert "state-dropped.json" not in text
    code, text, _ = drop(Meta(), Dsql(), config(role="dfr_replicator"), yes=False)
    assert text.startswith("dry run: nothing changed (no terminal to ask in)\n"
                           "admin state drop would drop _dfr_meta and print the statements that drop the\n"
                           "DSQL canary\n")


@pytest.mark.parametrize("aws", [None, SimpleNamespace(cluster_exists=lambda cluster: True)])
def test_dsql_out_of_reach_does_not_keep_meta_and_says_to_run_again(drop: Any, aws: Any) -> None:
    """The command to run again was in the middle of the screen, before _dfr_meta's line: it is
    last, as the next: line (finding X13), under a stop at the canary and what is done (the
    2026-12-18 skeleton). AWS saying the cluster is there changes nothing."""
    dsql = Dsql(down="connection timed out")
    meta = Meta()
    code, text, statements = drop(meta, dsql, aws=aws)
    assert code == ExitCode.RUNTIME_ERROR and statements == ["DROP DATABASE `_dfr_meta`"]
    # A person's command (S4): run again, it shows what is left and asks.
    assert text == ("stopped at the DSQL canary: DSQL did not answer\n"
                    "  done  _dfr_meta dropped\n"
                    "\n"
                    "next: [host] once DSQL answers, run it again:\n"
                    "    dfr admin state drop\n")
    assert not parses(text.splitlines()[-1]).yes
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # DSQL back: the rerun drops the canary, and _dfr_meta is already gone.
    dsql.down = None
    code, text, _ = drop(meta, dsql)
    assert code == ExitCode.OK and "dfr" not in dsql.schemas
    assert text == "done: the DSQL canary dropped\n"


def test_the_canary_of_a_deleted_dsql_cluster_went_with_it(drop: Any) -> None:
    """The DSQL cluster deleted before the fallback's teardown (the order the docs allow): the drop
    stopped at "not checked" each time and said to run it again once DSQL answers, which it never
    would; the teardown stopped there and the AWS part never ran. AWS says the cluster does not
    exist: the canary went with it (the 2026-12-07 output review, finding F2)."""
    gone = SimpleNamespace(cluster_exists=lambda cluster: cluster != "abc")
    meta, dsql = Meta(), Dsql(down="connection timed out")
    seen: list[admin_meta.Dropped] = []
    code, text, statements = drop(meta, dsql, aws=gone, seen=seen.append)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"]
    assert text == "done: _dfr_meta dropped\n"
    assert admin_meta.drop_record_lines(seen[0])[0] == "the DSQL canary went with the deleted DSQL cluster abc"
    assert [d.canary for d in seen] == ["gone"] and seen[0].canary_done and seen[0].cluster == "abc"
    code, text, _ = drop(meta, dsql, aws=gone)
    assert code == ExitCode.OK
    # One line that never wraps (the 2026-12-18 skeleton): a shorter reason when the long one
    # would not fit.
    assert text == "nothing to do: _dfr_meta does not exist, nor does the DSQL canary\n"
    # AWS that does not answer either: not checked, as before.
    def unknown(cluster: str) -> bool:
        raise ReplicatorError("cannot read DSQL cluster abc", why="timed out")

    code, text, _ = drop(Meta(), Dsql(down="connection timed out"), aws=SimpleNamespace(cluster_exists=unknown))
    assert code == ExitCode.RUNTIME_ERROR and text.startswith("stopped at the DSQL canary: DSQL did not answer\n")


def test_a_failed_canary_statement_is_reported_and_meta_still_goes(drop: Any) -> None:
    dsql = Dsql(fail_on="DROP SCHEMA")
    code, text, statements = drop(Meta(), dsql)
    assert code == ExitCode.RUNTIME_ERROR and statements == ["DROP DATABASE `_dfr_meta`"]
    # What DSQL said is the row that blocks (the 2026-12-18 skeleton).
    assert text == ("stopped at the DSQL canary: its drop failed\n"
                    "  ✗ DROP SCHEMA dfr failed: permission denied for schema dfr\n"
                    "  done  _dfr_meta dropped\n"
                    "\n"
                    "next: [host] once the cause is fixed, run it again:\n"
                    "    dfr admin state drop\n")
    assert "dfr" in dsql.schemas and not dsql.schemas["dfr"]


def test_refusals_change_nothing_on_dsql(drop: Any) -> None:
    dsql = Dsql()
    refused, _, statements = drop(Meta(running=True), dsql)
    assert isinstance(refused, ReplicatorError) and "refused: replication is on" in refused.what
    refused, _, _ = drop(Meta(frozen=True), dsql)
    assert isinstance(refused, ReplicatorError) and "frozen by rollback" in refused.what
    saved = [SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)]
    refused, _, _ = drop(Meta(saved=saved), dsql)
    assert isinstance(refused, ReplicatorError) and refused.what.startswith("1 saved trigger definition was "
                                                                            "never restored")
    assert dsql.sql == [] and "dfr" in dsql.schemas and statements == []


def test_a_rollback_in_progress_refuses_the_drop_and_the_reset(drop: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch B's review, B-C8: with run stopped, a drop or a reset would remove or empty
    _dfr_meta under a rollback at its questions. Both are refused while its lock is held (exit 1,
    nothing sent, the refusal's way out); a reset while a teardown holds its lock too. A
    teardown's own drop runs under the teardown's lock, so a drop is not refused for one; a row
    left over refuses nothing."""
    from dsql_fallback_replicator.meta import operation

    rollback = operation.InProgress("rollback", command="rollback", by="alice", pid=4242, host="ip-10-0-1-5",
                                    session=7, phase="at its questions", since=NOW)
    teardown = operation.InProgress("teardown", command="teardown", by="carol", session=8, phase="stopping replication",
                                    since=NOW)
    found: list[Any] = [rollback]
    monkeypatch.setattr(admin_meta.operation, "read", lambda db: list(found))
    dsql = Dsql()
    refused, _, statements = drop(Meta(), dsql)
    assert isinstance(refused, ReplicatorError) and refused.exit_code == 1 and refused.kind == "refused"
    assert refused.what.startswith("`admin state drop` refused: dfr rollback by alice is in progress (since ")
    assert refused.what.endswith(", at its questions); nothing changed")
    assert refused.why == "a drop now would remove _dfr_meta, where the rollback records its freeze"
    assert refused.action is not None and refused.action.startswith("it waits for an answer and has changed nothing")
    assert [c.text for c in refused.commands] == ["dfr status"]
    assert statements == [] and dsql.sql == []
    assert rendered_problems(format_error(refused), strict_width=True) == []
    # The reset, the same way, before its preview.
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: lease())
    target = Target()
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
    for entry, why in ((rollback, "a reset now would empty the replication state the rollback checks and records "
                                  "in"),
                       (teardown, "a reset now would empty the replication state the teardown reports and drops")):
        found[:] = [entry]
        with pytest.raises(ReplicatorError) as caught:
            admin_meta.run_reset(config(), services, yes=True, out=io.StringIO())  # type: ignore[arg-type]
        assert caught.value.what.startswith(f"`admin state reset` refused: {entry.who()} is in progress")
        assert caught.value.why == why
        assert not [sql for sql in target.sql if sql.startswith(("TRUNCATE", "UPDATE"))]
    # A teardown in progress, or a row left over: the drop goes on (its first refusal is the freeze's).
    found[:] = [teardown, replace(rollback, stale=True)]
    code, _, statements = drop(Meta(), Dsql())
    assert code == ExitCode.OK and statements


# --------------------------------------------------------------------------- a shared canary

KEPT = ("  ! the DSQL canary is kept: another replicator on this DSQL cluster writes\n"
        "    dfr._dfr_canary (it changed 1s ago, while this replicator is stopped)\n")
# One blank line before the next: (R-D of the 2026-12-08 output batch); its precondition opens it
# (the 2026-12-18 skeleton).
KEPT_NEXT = ("\n"
             "next: [host] once no other replicator writes it, drop the DSQL canary:\n"
             "    dfr admin state drop --drop-shared-canary\n")
WATCHING = ("the DSQL canary was written 2s ago: watching it for 15s for the writes of\n"
            "  another replicator on this cluster\n")


def test_a_canary_another_replicator_writes_is_kept(drop: Any) -> None:
    """Every replicator on a cluster with the same canary_schema writes the one row (id 1). It
    used to be dropped with the first replicator taken down; the others then lost their lag
    measurement, and rollback --apply refused its lag check, until init ran on each."""
    dsql = Dsql(readings=[(7, 2.0), (7, 3.0), (8, 1.0)])     # it changes while this run is stopped
    meta = Meta()
    code, text, statements = drop(meta, dsql)
    assert code == ExitCode.OK and dsql.sql == [] and dsql.schemas["dfr"] == {"_dfr_canary"}
    assert statements == ["DROP DATABASE `_dfr_meta`"]
    assert text == WATCHING + "done: _dfr_meta dropped\n" + KEPT + KEPT_NEXT
    assert rendered_problems(text, strict_width=True, tolerate=()) == []
    # Run again while the other replicator still writes it: kept, nothing else to drop.
    dsql.readings, dsql.reads = [(8, 2.0), (9, 1.0)], 0
    code, text, _ = drop(meta, dsql)
    assert code == ExitCode.OK and dsql.sql == []
    assert text == (WATCHING + "nothing to do: the DSQL canary is kept (another replicator writes it)\n"
                    + KEPT_NEXT)
    # The command as printed drops it without watching (it asks first: no --yes, S4).
    args = parses(text.splitlines()[-1])
    assert not args.yes and args.drop_shared_canary
    reads = dsql.reads
    code, text, _ = drop(meta, dsql, drop_shared_canary=True)
    assert code == ExitCode.OK and dsql.reads == reads
    assert dsql.sql == ["DROP TABLE dfr._dfr_canary", "DROP SCHEMA dfr"] and "dfr" not in dsql.schemas


def test_a_shared_canary_with_a_dedicated_role_prints_no_statements(drop: Any) -> None:
    """The statements for the DSQL admin role would take the canary from the other replicator
    just the same: they are printed only with the override."""
    dsql = Dsql(readings=[(7, 2.0), (8, 1.0)])
    code, text, _ = drop(Meta(), dsql, config(role="dfr_replicator"))
    assert code == ExitCode.OK and dsql.sql == [] and "DROP" not in text
    assert text == WATCHING + "done: _dfr_meta dropped\n" + KEPT + KEPT_NEXT
    code, text, _ = drop(Meta(exists=False), dsql, config(role="dfr_replicator"), drop_shared_canary=True)
    assert code == ExitCode.OK and dsql.sql == []
    assert "    DROP TABLE dfr._dfr_canary;\n    DROP SCHEMA dfr;\n" in text


def test_a_run_stopped_moments_ago_is_watched_for_one_interval_then_dropped(drop: Any) -> None:
    """dfr disable and then the drop: the last write is this replicator's own. The row is watched
    for canary_interval_seconds and a margin; nothing changes it, so it goes."""
    dsql = Dsql(readings=[(7, 2.0)])
    code, text, _ = drop(Meta(), dsql)
    assert code == ExitCode.OK and dsql.sql == ["DROP TABLE dfr._dfr_canary", "DROP SCHEMA dfr"]
    assert text == WATCHING + "done: _dfr_meta and the DSQL canary dropped\n"
    assert dsql.reads == 1 + 15
    # The window follows evidence.canary_interval_seconds.
    cfg = config()
    cfg = cfg.model_copy(update={"evidence": cfg.evidence.model_copy(update={"canary_interval_seconds": 60})})
    dsql = Dsql(readings=[(7, 50.0)])
    code, text, _ = drop(Meta(), dsql, cfg)
    assert code == ExitCode.OK and "watching it for 1m 5s" in text and dsql.reads == 1 + 65


def test_the_preview_names_the_override_with_every_flag(drop: Any) -> None:
    dsql = Dsql(readings=[(7, 2.0), (8, 1.0)])
    meta = Meta(frozen=True, saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)])
    code, text, _ = drop(meta, dsql, yes=False)
    assert code == ExitCode.CONFIG_ERROR and dsql.sql == [] and meta.exists
    # The preview's command keeps the canary; the override is on a line of its own.
    assert text.endswith("  the DSQL canary: kept, another replicator on this DSQL cluster writes\n"
                         "    dfr._dfr_canary (it changed 1s ago, while this replicator is stopped)\n"
                         "    drop it with the last replicator on this cluster; to drop it anyway:\n"
                         "    dfr admin state drop --drop-freeze --force --drop-shared-canary\n"
                         "  then the drop is recorded in state-dropped.json (the start of replication\n"
                         "    reads it)\n"
                         "\n"
                         "next: [host] drop all of it:\n"
                         "    dfr admin state drop --yes --drop-freeze --force\n")
    args = parses(text.split("to drop it anyway:\n")[1].splitlines()[0])
    assert args.drop_freeze and args.force and args.drop_shared_canary
    # Asked with the override, the preview's command keeps it.
    code, text, _ = drop(meta, dsql, yes=False, drop_shared_canary=True)
    assert text.endswith("\n    dfr admin state drop --yes --drop-freeze --force --drop-shared-canary\n")
    assert "watching" not in text and "table dfr._dfr_canary and schema dfr" in text


def test_the_override_in_the_preview_is_bold_on_a_terminal(drop: Any) -> None:
    """F4 of the review of 2026-12-08: the shared canary's override is a command to copy, bold
    after its indent with the screen's color, as the drop's own next: block is; the same text
    without it."""
    meta = Meta(frozen=True, saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)])
    _, plain_text, _ = drop(meta, Dsql(readings=[(7, 2.0), (8, 1.0)]), yes=False)
    _, text, _ = drop(meta, Dsql(readings=[(7, 2.0), (8, 1.0)]), yes=False, color=True)
    assert ("    drop it with the last replicator on this cluster; to drop it anyway:\n"
            "    \x1b[1mdfr admin state drop --drop-freeze --force --drop-shared-canary\x1b[0m\n") in text
    assert output.plain(text) == plain_text


def test_a_failed_watch_keeps_the_canary_and_says_to_run_again(drop: Any) -> None:
    dsql = Dsql(fail_on="SELECT seq")
    code, text, statements = drop(Meta(), dsql)
    assert code == ExitCode.RUNTIME_ERROR and dsql.sql == [] and statements == ["DROP DATABASE `_dfr_meta`"]
    assert text.startswith("stopped at the DSQL canary: DSQL did not answer\n")


@pytest.mark.parametrize("restore", [True, False])
def test_the_unrestored_trigger_hint_runs_as_printed(restore: bool) -> None:
    """It said 'Restore them with `dfr rollback --apply`', which is refused without --reason; and
    on a target being taken down a rollback is the wrong way: it freezes it and logs a rollback
    that never happened. The drop is the next: line; the rollback, for when the application moves
    to this target, is on a line of its own. Both parse as printed."""
    meta = Meta(saved=[SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)])
    cfg = config()
    cfg = cfg.model_copy(update={"rollback": cfg.rollback.model_copy(update={"restore_triggers": restore})})
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(admin_meta.schema, "schema_version", lambda db: schema.latest_version())
        mp.setattr(admin_meta.lease, "read_state", lambda db, **_: lease())
        mp.setattr(admin_meta.triggers, "saved", lambda db, pending_only=False: meta.saved)
        target = Target()
        services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target),
                                   open_dsql=lambda cfg: FakeDb(target))
        with pytest.raises(ReplicatorError) as caught:
            admin_meta.run_drop(cfg, services, yes=True, force=False, out=io.StringIO())  # type: ignore[arg-type]
    does = "re-creates it" if restore else "prints it for a DBA to create"
    # The screen: line 1 and the one next:, its label on one line (the 2026-12-18 skeleton).
    assert format_error(caught.value).splitlines() == [
        "error: 1 saved trigger definition was never restored: app.orders_audit",
        "",                                     # one blank line before next: (R-D)
        "next: [host] if the target is taken down too, drop it for good, confirmed:",   # its flag typed: S4
        "    dfr admin state drop --yes --force",
    ]
    # The why and the other way are the record's (--verbose).
    assert format_error(caught.value, verbose=True).splitlines()[1:5] == [
        "  why: the drop loses its saved definition",       # not "only in _dfr_meta" (re-test P-27)
        "       if the application moves to this target instead, roll back, which",      # wrapped at 76
        f"         {does}:",                    # a wrapped half 2 columns in (E9)
        '       dfr rollback',
    ]
    assert isinstance(caught.value, admin_meta.PendingTriggers)
    assert caught.value.names == ("app.orders_audit",) and not caught.value.frozen
    assert parses(caught.value.commands[0].text).force
    rollback = parses((caught.value.why or "").splitlines()[-1])
    # Plain dfr rollback: it checks, asks why and asks for the word (a person typed state drop
    # --yes, not rollback --apply, so the rollback is not printed confirmed: S4).
    assert rollback.mode == "rollback" and rollback.reason is None


def test_reset_names_the_init_it_needs(monkeypatch: pytest.MonkeyPatch) -> None:
    """It ended 'next: init (...)', which is not a command."""
    monkeypatch.setattr(admin_meta.schema, "require_current", lambda db: None)
    monkeypatch.setattr(admin_meta.lease, "read_state", lambda db, **_: lease())
    monkeypatch.setattr(admin_meta.lease, "queue_ahead_of_batches", lambda db: None)
    target = Target()
    services = SimpleNamespace(open_target=lambda cfg, admin=False: FakeDb(target))
    out = io.StringIO()
    assert admin_meta.run_reset(config(), services, yes=True, out=out) == ExitCode.OK  # type: ignore[arg-type]
    lines = out.getvalue().splitlines()
    assert lines[-2:] == ["next: [host] a first init again, with the baseline check:",
                          "    dfr init --confirm-migration-complete"]
    assert parses(lines[-1]).confirm_migration_complete


# --------------------------------------------------------------------------- the teardown lists

ROOT = Path(__file__).resolve().parents[2]


def _section(name: str, start: str) -> str:
    text = (ROOT / "docs" / name).read_text(encoding="utf-8")
    body = text[text.index(start):]
    return body[:body.index("\n---\n")]


TEARDOWN = {
    "getting-started.md": _section("getting-started.md", "## Part F. Taking the fallback down"),
    "getting-started.ko.md": _section("getting-started.ko.md", "## 파트 F. fallback 해체"),
    "runbook.md": _section("runbook.md", "### (m) Taking the fallback down"),
}


def _aws_commands(section: str) -> list[str]:
    """The aws commands of a section's code blocks, continuation lines joined."""
    commands, block, current = [], False, ""
    for line in section.splitlines():
        if line.strip().startswith("```"):
            block = not block
            continue
        if not block:
            continue
        current += line.strip().removesuffix("\\").strip() + " "
        if not line.rstrip().endswith("\\"):
            if current.startswith("aws "):
                commands.append(current.strip())
            current = ""
    return commands


def _code_blocks(section: str) -> list[list[str]]:
    blocks: list[list[str]] = []
    block: Optional[list[str]] = None
    for line in section.splitlines():
        if line.strip().startswith("```"):
            if block is None:
                block = []
            else:
                blocks.append(block)
                block = None
        elif block is not None:
            block.append(line.strip())
    return blocks


def test_the_guides_have_the_same_code_blocks_in_both_languages() -> None:
    """The Korean Part F step 8 had `<클론 이름>` in place of `<clone>` in its code block: the
    guides give the same commands, placeholders included, and translate only the prose. Part F
    and every other part."""
    assert _code_blocks(TEARDOWN["getting-started.ko.md"]) == _code_blocks(TEARDOWN["getting-started.md"])
    guides = [(ROOT / "docs" / name).read_text(encoding="utf-8") for name in TEARDOWN if name != "runbook.md"]
    english, korean = (_code_blocks(text) for text in guides)
    assert len(english) > 20 and english == korean


def _inline_aws(section: str) -> list[str]:
    """The aws commands a section names between backticks, in its prose."""
    return [" ".join(found.split()) for found in re.findall(r"`(aws [^`]+)`", section)]


# What the AWS part's fetched script deletes (dfr setup teardown): never a hand-written list.
_SCRIPT_DELETES = (("dsql", "delete-stream"), ("kinesis", "delete-stream"), ("iam", "delete-role"),
                   ("iam", "delete-role-policy"), ("cloudformation", "delete-stack"), ("ec2", "delete-security-group"))


def test_the_teardown_is_dfr_teardown_then_the_aws_part() -> None:
    """D38, S24: Part F of the guide (both languages) and runbook (m) take the fallback down with
    dfr teardown on the host (the final reports, stop and disable, the state drop that takes the
    canary), then the AWS part's one admin-shell line: ./dfr-run teardown gets the script itself,
    so no ./dfr-fetch line comes before it. The fetched script deletes in order and skips what is
    gone, so no hand-written list of aws deletes is left. The only canary SQL is runbook (m)'s, which
    dfr help m shows when the host part could not drop the canary: read twice first, since another
    replicator on the cluster may still write it (R2-1-SHARED-CANARY-DROP)."""
    for name, text in TEARDOWN.items():
        host, run = (text.index(c) for c in ("dfr teardown", "cd ~/dfr-setup && ./dfr-run teardown"))
        assert host < run, name
        assert "cd ~/dfr-setup && ./dfr-fetch teardown" not in text, name
        drops = re.findall(r"DROP (?:TABLE|SCHEMA) [^`]+", text)
        if name == "runbook.md":
            assert drops == ["DROP TABLE <canary_schema>._dfr_canary", "DROP SCHEMA <canary_schema>"], drops
            assert text.index("`SELECT written_at FROM <canary_schema>._dfr_canary` twice") < text.index("DROP"), name
        else:
            assert not drops, name
        listed = _aws_commands(text) + _inline_aws(text)
        assert not [c for c in listed if tuple(c.split()[1:3]) in _SCRIPT_DELETES], (name, listed)
        # Pasted into zsh, a '#' note is an argument: no comments on the admin shell's lines.
        assert not [c for c in _aws_commands(text) if "#" in c], name
    assert _aws_commands(TEARDOWN["getting-started.md"]) == _aws_commands(TEARDOWN["getting-started.ko.md"])


def test_the_teardown_commands_exist_in_the_aws_cli() -> None:
    """Each aws command left in the teardown sections (the SNS topic, for example) is an operation
    of its service with those parameters, and a wait is a waiter of its service (botocore's
    models, which the AWS CLI is built on). The AWS CLI's own options (--region, --query, --output,
    --no-cli-pager) are no parameter of the operation."""
    import botocore.session

    session = botocore.session.get_session()
    commands = [command for text in TEARDOWN.values() for command in _aws_commands(text) + _inline_aws(text)]
    for command in commands:
        words = shlex.split(command)
        service, operation = words[1], words[2]
        model = session.get_service_model(service)
        if operation == "wait":
            waiter = "".join(part.title() for part in words[3].split("-"))
            assert waiter in session.get_waiter_model(service).waiter_names, command
            operation = {"stream-not-exists": "get-stream"}[words[3]]
        names = {n.lower(): n for n in model.operation_names}
        name = names["".join(operation.split("-"))]
        members = {m.lower() for m in model.operation_model(name).input_shape.members}
        flags = {w[2:].replace("-", "") for w in words if w.startswith("--")} - {"region", "query", "output",
                                                                                 "noclipager"}
        assert flags <= members, (command, flags - members)


# --------------------------------------------------------------------------- the drop marker (S12)


def _marker(directory: Path) -> Any:
    from dsql_fallback_replicator import host_state

    path = directory / host_state.DROP_MARKER
    if not path.exists():
        return None
    import json

    return host_state.marker_from_json(json.loads(path.read_text(encoding="utf-8")))


@pytest.mark.parametrize("frozen", [False, True])
def test_a_drop_writes_the_marker_after_it_dropped_meta(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                         frozen: bool) -> None:
    """S12: once _dfr_meta is gone the freeze record and the watermarks are too; the marker in the
    state directory says when, who, whether a freeze record went with it, and which target."""
    import os
    import stat

    from dsql_fallback_replicator import host_state

    monkeypatch.setenv("DFR_BY", "dba")
    code, _, statements = _drop(monkeypatch, Meta(frozen=frozen), Dsql(), state_dir=tmp_path, drop_freeze=frozen)
    assert code == ExitCode.OK and statements == ["DROP DATABASE `_dfr_meta`"]
    marker = _marker(tmp_path)
    assert marker is not None and marker.frozen is frozen and marker.by == "dba"
    assert marker.of_target(host="db.cluster-x.ap-northeast-2.rds.amazonaws.com", port=3306, database="app")
    assert marker.dropped_at.tzinfo is not None
    assert stat.S_IMODE(os.stat(tmp_path / host_state.DROP_MARKER).st_mode) == 0o640
    # startup_plan reads it back as this target's drop.
    assert host_state.read_drop_marker(tmp_path, host="db.cluster-x.ap-northeast-2.rds.amazonaws.com", port=3306,
                                       database="app", config_path=tmp_path / "config.yaml") == marker


@pytest.mark.parametrize("case", ["refused while running", "refused while frozen", "refused for triggers",
                                  "no _dfr_meta", "declined", "previewed"])
def test_no_marker_unless_meta_was_dropped(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str) -> None:
    """The marker is written only after a successful drop of _dfr_meta: a refusal, a preview, a
    declined question or a drop with nothing on the target write none."""
    from .test_prompt import Terminal

    saved = [SavedTrigger("app.orders_audit", "app.orders", AUDIT, "", NOW, None)]
    meta, flags, ends = {
        "refused while running": (Meta(running=True), {}, None),
        "refused while frozen": (Meta(frozen=True), {}, None),
        "refused for triggers": (Meta(saved=saved), {}, None),
        "no _dfr_meta": (Meta(exists=False), {}, None),
        "declined": (Meta(), {"yes": False}, (Terminal("no\n"), Terminal())),
        "previewed": (Meta(), {"yes": False}, None),
    }[case]
    stdin, out = ends if ends is not None else (None, None)
    _drop(monkeypatch, meta, Dsql(), state_dir=tmp_path, stdin=stdin, out=out, **flags)  # type: ignore[arg-type]
    assert _marker(tmp_path) is None


def test_a_marker_that_cannot_be_written_is_an_error_after_the_drop(monkeypatch: pytest.MonkeyPatch,
                                                                    tmp_path: Path) -> None:
    """The drop is done; the error says the marker is missing, so the start does not know of it."""
    blocked = tmp_path / "not-a-directory"
    blocked.write_text("")
    code, text, statements = _drop(monkeypatch, Meta(frozen=True), Dsql(), state_dir=blocked, drop_freeze=True)
    assert statements == ["DROP DATABASE `_dfr_meta`"]
    assert text.endswith("\ndone: _dfr_meta and the DSQL canary dropped (with the freeze record)\n")
    assert isinstance(code, ReplicatorError) and "the drop marker" in code.what and "could not be written" in code.what
    assert code.action is not None and "before a first init" in code.action and "while frozen" in code.action


def test_a_state_directory_not_made_yet_is_made_for_the_marker(monkeypatch: pytest.MonkeyPatch,
                                                                tmp_path: Path) -> None:
    """Out of the service (DFR_STATE_DIR, the operator's home) the directory may not exist yet."""
    directory = tmp_path / "state" / "dsql-fallback-replicator"
    code, _, _ = _drop(monkeypatch, Meta(), Dsql(), state_dir=directory)
    assert code == ExitCode.OK and _marker(directory) is not None


def test_the_marker_goes_in_the_services_state_directory_by_default(monkeypatch: pytest.MonkeyPatch,
                                                                     tmp_path: Path) -> None:
    """Without services.state_dir: the service's state directory (DFR_STATE_DIR here), as
    startup_plan reads it."""
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path))
    code, _, _ = _drop(monkeypatch, Meta(), Dsql(), state_dir=None)  # type: ignore[arg-type]
    assert code == ExitCode.OK and _marker(tmp_path) is not None
