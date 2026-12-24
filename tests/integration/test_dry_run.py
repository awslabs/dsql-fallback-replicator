# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``run --dry-run`` against real databases (task 13; requirement 1-13): the start judgement
first (a freeze stops it before reading), then the read and the conversion, writing nothing; the
exit codes, no record read, and the JSON with its earlier keys."""

from __future__ import annotations

import io
import json
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli.shadow_cmd import run_shadow
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import checkpoint, lease
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from ..unit.cdc_records import change
from .conftest import KINESIS_CREATED, DbTarget, FakeAws, FakeDsql, make_services, open_db
from .test_run_replication import drop, dsql_of, prepare, run_until, target_state

pytestmark = pytest.mark.integration


def order(schema: str, pk: int, qty: Any, ts: int, *, tx: Optional[str] = None, total: int = 1,
          record: Optional[str] = None) -> bytes:
    tx = tx or f"tx{ts}"
    return change(f"{schema}.orders", "u", {"id": pk, "qty": qty, "note": tx, "price": "1.00", "placed": None}, ts,
                  tx=tx, record_id=record or f"{tx}-{pk}", total=total)


def services(target: DbTarget, schema: str, kinesis: FakeKinesis, aws: Optional[FakeAws] = None) -> Any:
    return make_services(target, kinesis=kinesis, aws=aws, dsql=FakeDsql(standin=dsql_of(schema)))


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


# --------------------------------------------------------------------------- run --dry-run (1-13)


def test_shadow_converts_and_judges_without_writing(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(2, created_at=KINESIS_CREATED)
        kinesis.put(order(schema, 1, 10, 500), kinesis.shard_ids[0])
        apply_all(target, cfg, kinesis, {1: 10})
        kinesis.put(order(schema, 1, 9, 400), kinesis.shard_ids[0])          # older than the target's
        kinesis.put(order(schema, 2, 20, 600), kinesis.shard_ids[1])
        kinesis.put(order(schema, 3, "not a number", 600, tx="bad"), kinesis.shard_ids[1])
        kinesis.put(b"{not json", kinesis.shard_ids[0])
        kinesis.put(change("other.table", "u", {"id": 1}, 600, tx="x"), kinesis.shard_ids[0])

        def snapshot() -> tuple[Any, ...]:
            return (target_state(target, schema), {k: v.sequence_number for k, v in checkpoints(target).items()},
                    scalar(target, f"SELECT count(*) FROM {meta(target, 'watermark')}"),
                    scalar(target, f"SELECT count(*) FROM {meta(target, 'dlq')}"),
                    scalar(target, f"SELECT heartbeat_seq FROM {meta(target, 'lease')} WHERE id = 1"),
                    scalar(target, f"SELECT count(*) FROM {meta(target, 'tx_ledger')}"))

        before = snapshot()
        out = io.StringIO()
        code = run_shadow(cfg, services(target, schema, kinesis), seconds=20, records=1000, out=out, as_json=True)
        result = json.loads(out.getvalue())
        assert snapshot() == before                                     # nothing written anywhere
        assert code == ExitCode.RUNTIME_ERROR and result["stopped"] == "caught up" and result["written"] == 0
        assert result["exit_code"] == 1 and result["command"] == "dry run"
        assert [i["code"] for i in result["items"] if i["mark"] in ("fail", "warn")] == [
            "conversion_failed", "unparseable", "unmapped_tables"], result["items"]
        orders = result["tables"][f"{schema}.orders"]
        assert (orders["converted"], orders["would_apply"], orders["older_than_target"]) == (2, 1, 1), result
        assert sum(orders["failed"].values()) == 1
        assert result["unparseable"] == 1 and result["unmapped"] == {"other.table": 1}
        assert all("not a number" not in json.dumps(s) for s in result["failure_samples"])
        # The default screen: a row each and one next:, the first blocker's help (the 2026-12-18
        # redesign); the notes that cite the guide and point to --verbose are the full rendering's.
        out = io.StringIO()
        run_shadow(cfg, services(target, schema, kinesis), seconds=20, records=1000, out=out)
        lines = out.getvalue().splitlines()
        rows = [line for line in lines if line.startswith(("  ✗ ", "  ! "))]
        assert rows[0].startswith(f"  ✗ 1 record did not convert in {schema}.orders ("), lines   # its code's count
        assert rows[1:] == ["  ✗ 1 record is not a CDC record the replicator can read",
                            "  ! records of 1 table the DSQL catalog cache does not know (other.table 1)"], lines
        assert lines[-2:] == ["next: [host] read what to do:", "    dfr help conversion_failed"]
        assert "runbook" not in out.getvalue() and "--verbose" not in out.getvalue()
        assert snapshot() == before
        out = io.StringIO()
        run_shadow(cfg, services(target, schema, kinesis), seconds=20, records=2, out=out)
        text = " ".join(out.getvalue().split())
        assert "(stopped: record limit), nothing was written" in text
        assert snapshot() == before
    finally:
        drop(target, schema)


def test_nothing_new_to_read_passes_with_a_look_and_says_to_start(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put(order(schema, 1, 10, 500))
        apply_all(target, cfg, kinesis, {1: 10})
        out = io.StringIO()
        code = run_shadow(cfg, services(target, schema, kinesis), seconds=20, records=1000, out=out)
        text = out.getvalue()
        assert code == ExitCode.OK, text
        assert text.startswith("dry run passed: 1 item needs a look;\n0 records from 1 shard in "), text
        # No [code] on the default screen (the 2026-12-18 redesign); the next: tagged.
        assert "[no_records]" not in text and "  ! CDC records  no CDC record was read" in text
        assert "    dfr run --dry-run --duration 2m" in text
        assert text.endswith("\nnext: [host] start replication:\n    dfr start\n"), text
    finally:
        drop(target, schema)


def test_a_frozen_target_stops_before_reading(target: DbTarget) -> None:
    schema, cfg = setup(target)
    try:
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        kinesis.put(order(schema, 1, 10, 500))
        apply_all(target, cfg, kinesis, {1: 10})
        kinesis.put(order(schema, 2, 20, 600))
        db = open_db(target)
        try:
            lease.freeze(db, "ops", "test")
        finally:
            db.close()
        out = io.StringIO()
        code = run_shadow(cfg, services(target, schema, kinesis), seconds=20, records=1000, out=out, as_json=True)
        result = json.loads(out.getvalue())
        assert code == 1 and result["exit_code"] == 1
        assert (result["stopped"], result["records"], result["shards"], result["tables"]) == \
            ("before reading", 0, 0, {})
        assert [i["code"] for i in result["items"] if i["mark"] == "fail"] == ["frozen"]
        assert result["verdict"] == "dry run failed: 1 item blocks it; nothing was read or written"
    finally:
        drop(target, schema)
