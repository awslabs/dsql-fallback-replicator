# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``admin checkpoint | dlq | mapping`` against real databases (task 13; requirements 7-5, 7-6,
7-13, 8-7, 17-10~12, 19-16). ``run --dry-run`` is in test_dry_run.py. ``mapping refresh`` and
``checkpoint replay`` ask before they write (§7.5): without a terminal they only show what they
would do."""

from __future__ import annotations

import io
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import pytest
import yaml

from dsql_fallback_replicator.cli import admin_checkpoint, admin_dlq, admin_mapping
from dsql_fallback_replicator.cli.output import NO_TERMINAL, is_copy_marker
from dsql_fallback_replicator.cli.prompt import Gate
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.mapping.derive import derive_mappings
from dsql_fallback_replicator.meta import checkpoint, init_record, run_mapping, stream_identity
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.supervisor.catalog_refresh import known_tables
from dsql_fallback_replicator.target.catalog import collect_target_catalog, load_catalog

from ..unit.cdc_records import change
from .conftest import KINESIS_CREATED, DbTarget, FakeAws, FakeDsql, make_services, open_db
from .test_run_replication import drop, dsql_of, prepare, run_until, target_state
from .test_supervisor_run import run_with

pytestmark = pytest.mark.integration


def order(schema: str, pk: int, qty: Any, ts: int, *, tx: Optional[str] = None, total: int = 1,
          record: Optional[str] = None) -> bytes:
    tx = tx or f"tx{ts}"
    return change(f"{schema}.orders", "u", {"id": pk, "qty": qty, "note": tx, "price": "1.00", "placed": None}, ts,
                  tx=tx, record_id=record or f"{tx}-{pk}", total=total)


def services(target: DbTarget, schema: str, kinesis: FakeKinesis, aws: Optional[FakeAws] = None) -> Any:
    return make_services(target, kinesis=kinesis, aws=aws, dsql=FakeDsql(standin=dsql_of(schema)))


def sql(target: DbTarget, *statements: str, params: tuple[Any, ...] = ()) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement, params)
        db.commit()
    finally:
        db.close()


def reset_note(target: DbTarget) -> Optional[init_record.ResetNote]:
    db = open_db(target)
    try:
        note = init_record.reset_note(db)
        db.rollback()
        return note
    finally:
        db.close()


def scalar(target: DbTarget, statement: str, params: tuple[Any, ...] = ()) -> Any:
    db = open_db(target)
    try:
        row = db.fetchone(statement, params)
        db.rollback()
        return row[0] if row else None
    finally:
        db.close()


def meta(target: DbTarget, table: str) -> str:
    return ('`_dfr_meta`.`' + table + '`') if target.engine == "aurora-mysql" else f'"_dfr_meta"."{table}"'


def q(target: DbTarget, schema: str, table: str = "orders") -> str:
    return f"`{schema}`.`{table}`" if target.engine == "aurora-mysql" else f'"{schema}"."{table}"'


def apply_all(target: DbTarget, cfg: ReplicatorConfig, kinesis: FakeKinesis, expected: dict[int, int]) -> None:
    code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, cfg_schema(cfg)) == expected)
    assert error is None and code == ExitCode.OK, logs[-3000:]
    assert target_state(target, cfg_schema(cfg)) == expected


_SCHEMAS: dict[int, str] = {}


def cfg_schema(cfg: ReplicatorConfig) -> str:
    return _SCHEMAS[id(cfg)]


def setup(target: DbTarget, **config: Any) -> tuple[str, ReplicatorConfig]:
    schema, cfg = prepare(target, **config)
    _SCHEMAS[id(cfg)] = schema
    return schema, cfg


def checkpoints(target: DbTarget) -> dict[str, checkpoint.CheckpointRow]:
    db = open_db(target)
    try:
        rows = checkpoint.rows(db)
        db.rollback()
        return {r.shard_id: r for r in rows}
    finally:
        db.close()


# --------------------------------------------------------------------------- checkpoint show / reset


def test_checkpoint_show_and_reset(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        for i in range(1, 7):
            kinesis.put(order(schema, i, i * 10, 1000 + i), kinesis.shard_ids[i % 2])
        apply_all(target, cfg, kinesis, {i: i * 10 for i in range(1, 7)})
        svc = services(target, schema, kinesis)

        out = io.StringIO()
        assert admin_checkpoint.run_show(cfg, svc, out=out, as_json=True) == ExitCode.OK
        shards = {s["shard_id"]: s for s in json.loads(out.getvalue())["shards"]}
        assert set(shards) == set(kinesis.shard_ids)
        assert all(s["sequence_number"] and s["last_change_at"] and s["reset_position"] is None for s in shards.values())
        out = io.StringIO()
        admin_checkpoint.run_show(cfg, svc, out=out)
        text = out.getvalue()
        assert text.startswith("shards: 2 open · 0 closed · all caught up") and "last change" in text, text
        assert all(s["sequence_number"] not in text for s in shards.values())      # --verbose, --json

        def reset(**kwargs: Any) -> str:
            text = io.StringIO()
            options: dict[str, Any] = {"shards": [], "all_shards": False, "to": None, "to_timestamp": None,
                                       "yes": True, "acknowledge_stream_replaced": False}
            options.update(kwargs)
            assert admin_checkpoint.run_reset(cfg, svc, out=text, **options) == ExitCode.OK
            return text.getvalue()

        # Without --yes and without a terminal: the preview, and exit 0 (D14).
        preview = io.StringIO()
        assert admin_checkpoint.run_reset(cfg, svc, out=preview, shards=[], all_shards=True, to="trim-horizon",
                                          to_timestamp=None, yes=False, acknowledge_stream_replaced=False,
                                          verbose=True) == ExitCode.CONFIG_ERROR  # a write that only previewed exits 2 (the benchmark review, rank 10)
        text = preview.getvalue()
        # Line 1 the dry run and why, the preview's verdict under it (the 2026-12-18 skeleton).
        assert f"{NO_TERMINAL}\ncheckpoint reset would move {len(kinesis.shard_ids)} shards" in text
        assert "moves back to the oldest record Kinesis holds" in " ".join(text.split()), text
        assert "    dfr admin checkpoint reset --all --to oldest --yes" in text.splitlines()
        assert all(r.sequence_number for r in checkpoints(target).values())            # nothing moved
        assert reset_note(target) is None                                              # nor noted
        with pytest.raises(ConfigError, match="--shard ID"):
            reset(to="trim-horizon")
        with pytest.raises(ReplicatorError, match="not in the stream"):
            reset(shards=["shardId-999"], to="trim-horizon")
        old = (datetime.now(timezone.utc) - timedelta(hours=200)).isoformat()
        with pytest.raises(ReplicatorError, match="older than the Kinesis retention"):
            reset(all_shards=True, to_timestamp=old)
        sql(target, f"UPDATE {meta(target, 'lease')} SET owner_id = 'i-0other:1:1', heartbeat_at = "
                    f"{'UTC_TIMESTAMP(6)' if target.engine == 'aurora-mysql' else 'now()'} WHERE id = 1")
        with pytest.raises(ReplicatorError, match="replication is on"):
            reset(all_shards=True, to="trim-horizon")
        sql(target, f"UPDATE {meta(target, 'lease')} SET owner_id = NULL, heartbeat_at = NULL WHERE id = 1")

        first = kinesis.shard_ids[0]
        text = reset(shards=[first], to="trim-horizon")
        assert text.startswith("done: 1 shard reset; it starts at the oldest record Kinesis holds\n")
        assert "admin resync" in text
        # Noted with the reset, as replication had started: init keeps its pass over it (P0 still-open #21).
        note = reset_note(target)
        assert note is not None and note.started_before
        rows = checkpoints(target)
        assert rows[first].sequence_number is None and rows[first].reset_position == "trim-horizon"
        assert rows[kinesis.shard_ids[1]].sequence_number is not None
        # The target drifted on a key the shard holds: reading it again only fills what LWW allows.
        sql(target, f"UPDATE {q(target, schema)} SET qty = 999 WHERE id = 2")
        code, error, logs = run_until(target, cfg, kinesis,
                                      lambda: checkpoints(target)[first].sequence_number is not None)
        assert error is None and code == ExitCode.OK, logs[-2000:]
        assert target_state(target, schema) == {1: 10, 2: 999, 3: 30, 4: 40, 5: 50, 6: 60}   # equal ts: kept
        rows = checkpoints(target)
        assert rows[first].sequence_number is not None and rows[first].reset_position is None

        recent = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        text = reset(all_shards=True, to_timestamp=recent)
        assert text.startswith("done: 2 shards reset; they start at ")
        assert {r.reset_position for r in checkpoints(target).values()} == {"at-timestamp"}
    finally:
        drop(target, schema)


def test_reset_acknowledges_a_replaced_stream(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED + timedelta(days=2))
        aws = FakeAws()
        aws.kinesis = replace(aws.kinesis, created_at=KINESIS_CREATED + timedelta(days=2))   # re-created stream
        svc = services(target, schema, kinesis, aws)
        options: dict[str, Any] = {"shards": [], "all_shards": True, "to": "trim-horizon", "to_timestamp": None,
                                   "yes": True}
        with pytest.raises(ReplicatorError, match="replaced since init"):
            admin_checkpoint.run_reset(cfg, svc, out=io.StringIO(), acknowledge_stream_replaced=False, **options)
        with pytest.raises(ConfigError, match="needs --all"):
            admin_checkpoint.run_reset(cfg, svc, out=io.StringIO(), acknowledge_stream_replaced=True,
                                       **{**options, "all_shards": False, "shards": [kinesis.shard_ids[0]]})
        out = io.StringIO()
        # With --verbose (the full rendering, which the record keeps): the streams recorded, and
        # the reload after the start (the default screen's next: is its first step only).
        admin_checkpoint.run_reset(cfg, svc, out=out, acknowledge_stream_replaced=True, verbose=True, **options)
        assert "recorded the current streams" in " ".join(out.getvalue().split())
        # Both commands ask, so each is the last line of its block: one line each, the second under
        # then: (a command that asks is the last line of its copy block), and no markers.
        lines = out.getvalue().splitlines()
        assert [line.strip() for line in lines[-3:]] == ["dfr start", "then: load every table from DSQL:",
                                                         "dfr admin resync --all"]
        assert not any(is_copy_marker(line) for line in lines[-4:])
        db = open_db(target)
        try:
            stored = stream_identity.read_identity(db)
            db.rollback()
        finally:
            db.close()
        assert stored is not None and stored.kinesis_created_at == KINESIS_CREATED + timedelta(days=2)
        kinesis.put(order(schema, 1, 5, 2000))
        code, error, logs = run_with(cfg, svc, lambda: target_state(target, schema) == {1: 5})
        assert error is None and code == ExitCode.OK, logs[-2000:]
    finally:
        drop(target, schema)


# --------------------------------------------------------------------------- checkpoint replay (19-16)


def test_replay_restores_lost_changes_and_never_overwrites_newer_ones(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        shard = kinesis.shard_ids[0]
        first = kinesis.put(order(schema, 1, 10, 100))
        kinesis.put(order(schema, 2, 20, 200))
        last = kinesis.put(order(schema, 3, 30, 300))
        apply_all(target, cfg, kinesis, {1: 10, 2: 20, 3: 30})
        newer = kinesis.put(order(schema, 1, 11, 400))
        apply_all(target, cfg, kinesis, {1: 11, 2: 20, 3: 30})
        before = {k: v.sequence_number for k, v in checkpoints(target).items()}

        # A lost change: row and watermark gone, as if never applied.
        sql(target, f"DELETE FROM {q(target, schema)} WHERE id = 2")
        sql(target, f"DELETE FROM {meta(target, 'watermark')} WHERE table_key = %s AND pk = '2'",
            params=(f"{schema}.orders",))
        svc = services(target, schema, kinesis)
        # Without a terminal and without --yes: what it would apply again, and nothing applied (§7.5).
        out = io.StringIO()
        code = admin_checkpoint.run_replay(cfg, svc, shard=shard, from_seq=first.sequence_number,
                                           to_seq=last.sequence_number, table=None, pk=[], since=None, out=out,
                                           gate=Gate("preview"))
        assert code == 2, out.getvalue()
        assert " ".join(out.getvalue().split()).startswith(
            f"{NO_TERMINAL} checkpoint replay would apply 3 records again"), out.getvalue()
        assert target_state(target, schema) == {1: 11, 3: 30}                  # id 2 still missing
        # In a terminal, declined: nothing applied either.
        out = io.StringIO()
        code = admin_checkpoint.run_replay(cfg, svc, shard=shard, from_seq=first.sequence_number,
                                           to_seq=last.sequence_number, table=None, pk=[], since=None, out=out,
                                           gate=Gate("ask", io.StringIO("no\n"), out))
        assert code == ExitCode.OK and 'cancelled: nothing changed (got "no", not yes)\n' in out.getvalue()
        assert target_state(target, schema) == {1: 11, 3: 30}
        out = io.StringIO()
        code = admin_checkpoint.run_replay(cfg, svc, shard=shard, from_seq=first.sequence_number,
                                           to_seq=last.sequence_number, table=None, pk=[], since=None, out=out,
                                           as_json=True)
        report = json.loads(out.getvalue())
        assert code == ExitCode.OK
        assert (report["read"], report["applied"], report["lww_skipped"]) == (3, 1, 2), report
        assert target_state(target, schema) == {1: 11, 2: 20, 3: 30}          # id 1 keeps the newer change
        assert {k: v.sequence_number for k, v in checkpoints(target).items()} == before
        assert newer.sequence_number == before[shard]

        # By key: only that key's records are applied.
        sql(target, f"DELETE FROM {q(target, schema)} WHERE id = 3")
        sql(target, f"DELETE FROM {meta(target, 'watermark')} WHERE table_key = %s AND pk = '3'",
            params=(f"{schema}.orders",))
        out = io.StringIO()
        since = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        admin_checkpoint.run_replay(cfg, svc, shard=None, from_seq=None, to_seq=None, table=f"{schema}.orders",
                                    pk=["3"], since=since, out=out, as_json=True)
        report = json.loads(out.getvalue())
        assert (report["read"], report["matched"], report["applied"]) == (4, 1, 1), report
        assert target_state(target, schema) == {1: 11, 2: 20, 3: 30}
        with pytest.raises(ConfigError):
            admin_checkpoint.run_replay(cfg, svc, shard=shard, from_seq="1", to_seq=None, table=None, pk=[],
                                        since=None, out=io.StringIO())
    finally:
        drop(target, schema)


def test_replay_completes_an_unfinished_transaction_but_reopens_none(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        a = kinesis.put(order(schema, 1, 10, 100, tx="big", total=2))
        apply_all(target, cfg, kinesis, {1: 10})
        assert scalar(target, f"SELECT status FROM {meta(target, 'tx_ledger')} WHERE tx_id = 'big'") == "open"
        b = kinesis.put(order(schema, 2, 20, 100, tx="big", total=2))       # arrives; run is not running
        svc = services(target, schema, kinesis)
        out = io.StringIO()
        admin_checkpoint.run_replay(cfg, svc, shard=kinesis.shard_ids[0], from_seq=a.sequence_number,
                                    to_seq=b.sequence_number, table=None, pk=[], since=None, out=out, as_json=True)
        report = json.loads(out.getvalue())
        assert report["ledger_completed"] == 1 and report["applied"] == 1
        assert scalar(target, f"SELECT status FROM {meta(target, 'tx_ledger')} WHERE tx_id = 'big'") == "complete"
        sql(target, f"DELETE FROM {meta(target, 'tx_ledger')}")             # cleaned up long ago
        out = io.StringIO()
        admin_checkpoint.run_replay(cfg, svc, shard=kinesis.shard_ids[0], from_seq=a.sequence_number,
                                    to_seq=b.sequence_number, table=None, pk=[], since=None, out=out, as_json=True)
        assert json.loads(out.getvalue())["ledger_skipped"] == 1
        assert scalar(target, f"SELECT count(*) FROM {meta(target, 'tx_ledger')}") == 0
    finally:
        drop(target, schema)


# --------------------------------------------------------------------------- dlq (8-7)


def test_dlq_list_replay_and_purge(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        sql(target, f"ALTER TABLE {q(target, schema)} ADD CONSTRAINT qty_small CHECK (qty < 1000)")
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put(order(schema, 1, 5000, 100))           # the target's CHECK rejects it: dead letter
        kinesis.put(order(schema, 2, 7000, 100, tx="tx2"))
        kinesis.put(order(schema, 3, 3, 100, tx="tx3"))
        code, error, logs = run_until(target, cfg, kinesis, lambda: scalar(
            target, f"SELECT count(*) FROM {meta(target, 'dlq')}") == 2 and target_state(target, schema) == {3: 3})
        assert error is None, logs[-2000:]
        svc = services(target, schema, kinesis)

        out = io.StringIO()
        admin_dlq.run_list(cfg, svc, status="pending", table=None, limit=50, out=out, as_json=True)
        listed = json.loads(out.getvalue())
        assert listed["counts"] == {"pending": 2}
        ids = sorted(x["id"] for x in listed["letters"])
        assert all(x["table"] == f"{schema}.orders" and x["error_class"] == "permanent" for x in listed["letters"])

        # Still rejected: folded into the same dead letter, attempts + 1, no second row.
        out = io.StringIO()
        assert admin_dlq.run_replay(cfg, svc, ids=[ids[0]], replay_all=False, out=out, as_json=True, yes=True) == 1
        assert json.loads(out.getvalue())["replayed"][0]["outcome"] == "dead-lettered again"
        assert scalar(target, f"SELECT count(*) FROM {meta(target, 'dlq')}") == 2
        assert scalar(target, f"SELECT attempts FROM {meta(target, 'dlq')} WHERE id = %s", (ids[0],)) == 2

        # Cause fixed; meanwhile a newer change of key 2 was applied.
        sql(target, f"ALTER TABLE {q(target, schema)} DROP {'CHECK' if target.engine == 'aurora-mysql' else 'CONSTRAINT'}"
                    " qty_small")
        kinesis.put(order(schema, 2, 8, 200, tx="tx4"))
        code, error, logs = run_until(target, cfg, kinesis, lambda: target_state(target, schema) == {2: 8, 3: 3})
        assert error is None, logs[-2000:]
        # Without --yes and a terminal: a preview, nothing replayed (D14).
        out = io.StringIO()
        assert admin_dlq.run_replay(cfg, svc, ids=[], replay_all=True, out=out,
                                    stdin=io.StringIO()) == ExitCode.CONFIG_ERROR  # a write that only previewed exits 2 (the benchmark review, rank 10)
        assert out.getvalue().startswith(f"{NO_TERMINAL}\ndlq replay would apply 2 pending dead letters")
        assert out.getvalue().endswith("    dfr admin dlq replay --all --yes\n")
        assert scalar(target, f"SELECT count(*) FROM {meta(target, 'dlq')} WHERE status = 'replayed'") == 0
        out = io.StringIO()
        assert admin_dlq.run_replay(cfg, svc, ids=[], replay_all=True, out=out, yes=True) == ExitCode.OK
        text = out.getvalue()
        joined = " ".join(text.split())                                    # wrapped at 76 (S27)
        assert joined.startswith("done: 1 applied · 1 skipped (a newer change is applied)")
        assert f"  ✓ #{ids[0]}  {schema}.orders  applied" in text
        assert f"✓ #{ids[1]} {schema}.orders skipped: a newer change of this key is already applied" in joined
        assert target_state(target, schema) == {1: 5000, 2: 8, 3: 3}
        assert scalar(target, f"SELECT count(*) FROM {meta(target, 'dlq')} WHERE status = 'replayed'") == 2

        preview = io.StringIO()
        assert admin_dlq.run_purge(cfg, svc, ids=[], purge_all=False, replayed=True, yes=False, out=preview,
                                   stdin=io.StringIO()) == ExitCode.CONFIG_ERROR  # previewed: exit 2 (rank 10)
        assert " ".join(preview.getvalue().split()) == (
            f"{NO_TERMINAL} dlq purge would delete 2 replayed dead letters (ids {ids[0]}, {ids[1]}) "
            "next: [host] delete them: dfr admin dlq purge --replayed --yes")       # the offer alone: a dry run (G06)
        assert scalar(target, f"SELECT count(*) FROM {meta(target, 'dlq')}") == 2       # nothing deleted
        out = io.StringIO()
        admin_dlq.run_purge(cfg, svc, ids=[], purge_all=False, replayed=True, yes=True, out=out)
        assert out.getvalue() == "done: 2 dead letters deleted (2 replayed, none pending)\n"
    finally:
        drop(target, schema)


# --------------------------------------------------------------------------- mapping (17-10~12)


def test_mapping_show_refresh_and_export(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        svc = services(target, schema, FakeKinesis(1, created_at=KINESIS_CREATED))
        out = io.StringIO()
        admin_mapping.run_show(cfg, svc, table=f"{schema}.orders", out=out, as_json=True)
        [orders] = json.loads(out.getvalue())["tables"]
        assert orders["target_key"] == ["id"] and orders["dsql_pk"] == ["id"]
        qty = next(c for c in orders["columns"] if c["target"] == "qty")
        assert qty["dsql_type"] == "int4" and qty["exact"] is True
        out = io.StringIO()
        admin_mapping.run_show(cfg, svc, table=None, out=out, every=True)
        # The target after "→" only when its name differs (the hands-on re-test, P-10 (5)).
        assert any(line.startswith(f"{schema}.orders  ") for line in out.getvalue().splitlines())
        assert "row key" in out.getvalue() and f"{schema}.orders →" not in out.getvalue()
        out = io.StringIO()
        admin_mapping.run_show(cfg, svc, table=None, out=out)             # nothing needs a look: no table listed
        # The way to every table is the screen's one next: (no More: line, the 2026-12-18 redesign).
        assert f"{schema}.orders" not in out.getvalue() and out.getvalue().splitlines()[-3:] == [
            "", "next: [host] see every table:", "    dfr status --tables --verbose"]
        assert "More:" not in out.getvalue()

        # A new DSQL table without a target table, then a column on both sides.
        standin = dsql_of(schema)()
        try:
            standin.execute(f'CREATE TABLE "{schema}".events (id bigint PRIMARY KEY, body text)')
            standin.execute(f'ALTER TABLE "{schema}".orders ADD COLUMN extra integer')
            standin.commit()
        finally:
            standin.close()
        sql(target, f"ALTER TABLE {q(target, schema)} ADD COLUMN extra INTEGER")

        def stored() -> tuple[Any, Any]:
            db = open_db(target)
            try:
                found = (load_catalog(db, "dsql"), run_mapping.pending_request(db))
                db.rollback()
                return found
            finally:
                db.close()

        cached_before, request_before = stored()
        # Without a terminal and without --yes: what would change, nothing stored, run not asked (§7.5).
        out = io.StringIO()
        assert admin_mapping.run_refresh(cfg, svc, out=out, gate=Gate("preview")) == 2
        assert " ".join(out.getvalue().split()).startswith(
            f"{NO_TERMINAL} mapping refresh would cache the catalogs: 1 table changed"), out.getvalue()
        assert "    dfr admin mapping refresh --yes" in out.getvalue().splitlines()
        cached_after, request_after = stored()
        assert cached_after is not None and cached_before is not None
        assert cached_after.taken_at == cached_before.taken_at and request_after == request_before
        assert "extra" not in cached_after.tables[f"{schema}.orders"].column_types
        # In a terminal, declined: the same.
        out = io.StringIO()
        assert admin_mapping.run_refresh(cfg, svc, out=out, gate=Gate("ask", io.StringIO("\n"), out)) == 0
        assert out.getvalue().endswith("cancelled: nothing changed (got an empty line, not yes)\n\n"
                                       "next: [host] to go ahead after all, run it again:\n"
                                       "    dfr admin mapping refresh\n") and stored()[0].taken_at == \
            cached_before.taken_at
        out = io.StringIO()
        admin_mapping.run_refresh(cfg, svc, out=out, verbose=True)
        text = out.getvalue()
        assert f"dsql {schema}.orders: column extra added (int4)" in text and f"dsql {schema}.events: table added" in text
        joined = " ".join(line.strip() for line in text.splitlines())
        assert "new → unmapped-new: a new DSQL table the target does not have; a rollback loses its rows" in joined
        assert text.startswith("done: 1 table changed; the replicator reads it when it starts"), text
        # It asks run to take the new mapping (D42): run's status job answers the request.
        db = open_db(target)
        try:
            assert run_mapping.pending_request(db) is not None
            db.rollback()
        finally:
            db.close()
        sql(target, f"CREATE TABLE {q(target, schema, 'events')} (id BIGINT PRIMARY KEY, body TEXT)")
        out = io.StringIO()
        admin_mapping.run_refresh(cfg, svc, out=out)
        # One row per table and next: its copy (the 2026-12-18 skeleton); the class change
        # (unmapped-new → ok, or ok-with-warnings) is the full rendering's.
        assert (f"! {schema}.events: its rows written before now are not on the target"
                in " ".join(out.getvalue().split())), out.getvalue()
        assert f"    dfr admin resync --tables {schema}.events" in out.getvalue().splitlines()     # it asks (S4)
        db = open_db(target)
        try:
            cached = load_catalog(db, "dsql")
            db.rollback()
        finally:
            db.close()
        assert cached is not None and "extra" in cached.tables[f"{schema}.orders"].column_types
        assert f"{schema}.events" not in known_tables(cached)        # the first init's set is kept

        out = io.StringIO()
        admin_mapping.run_export(cfg, svc, config_label="t.yaml", out=out)
        exported = yaml.safe_load(out.getvalue())
        assert exported["mapping"]["table_overrides"][f"{schema}.orders"] == f"{schema}.orders"
        reloaded = target.config(mapping=exported["mapping"])
        db = open_db(target)
        try:
            target_catalog = collect_target_catalog(db, [schema])
            db.rollback()
        finally:
            db.close()
        assert cached is not None
        again = derive_mappings(cached, target_catalog, reloaded.mapping, target.engine,
                                known_source_tables=known_tables(cached))
        original = derive_mappings(cached, target_catalog, cfg.mapping, target.engine,
                                   known_source_tables=known_tables(cached))
        for key, mapping in original.tables.items():
            assert again.tables[key].target_key == mapping.target_key
            assert again.tables[key].classification == mapping.classification
            assert [(c.name, c.source_name) for c in again.tables[key].columns] == \
                [(c.name, c.source_name) for c in mapping.columns]
    finally:
        drop(target, schema)
