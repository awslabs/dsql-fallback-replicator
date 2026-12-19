# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``verify`` against real databases (tasks 10.1, 10.2; requirements 13-1~7, 19-11~13; design §8).
``admin resync`` is in test_resync.py."""

from __future__ import annotations

import io
import json
import time
from typing import Any

import pytest

from dsql_fallback_replicator.cli.admin_tables import run_snapshot
from dsql_fallback_replicator.cli.verify_cmd import run_verify, run_verify_row
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.meta import verify_log
from dsql_fallback_replicator.source import dsql_rows
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis

from .conftest import KINESIS_CREATED, DbTarget, FakeDsql, make_services, open_db
from .test_run_replication import drop, dsql_of, prepare
from .test_supervisor_run import FAST, canary_payload, run_with, status_doc

pytestmark = pytest.mark.integration


def dsql_sql(schema: str, *statements: str) -> None:
    db = dsql_of(schema)()
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def target_sql(target: DbTarget, *statements: str) -> None:
    db = open_db(target)
    try:
        for statement in statements:
            db.execute(statement)
        db.commit()
    finally:
        db.close()


def services(target: DbTarget, schema: str, **kwargs: Any) -> Any:
    return make_services(target, dsql=FakeDsql(standin=dsql_of(schema)), **kwargs)


def q(target: DbTarget, schema: str, table: str) -> str:
    return f"`{schema}`.`{table}`" if target.engine == "aurora-mysql" else f'"{schema}".{table}'


def seed_orders(schema: str, ids: range) -> None:
    dsql_sql(schema, f'INSERT INTO "{schema}".orders (id, qty, note, price, placed) VALUES '
             + ", ".join(f"({i}, {i * 10}, 'n{i}', {i}.25, '2026-11-01 12:00:{i % 60:02d}+00')" for i in ids))


def snapshot(target: DbTarget, schema: str, cfg: Any, *, tables: str = "", chunk_rows: int = 4, restart: bool = False,
             **service_args: Any) -> tuple[int, str]:
    out = io.StringIO()
    code = run_snapshot(cfg, services(target, schema, **service_args), tables=tables or f"{schema}.orders",
                        chunk_rows=chunk_rows, restart=restart, out=out, yes=True)
    return code, out.getvalue()


def verify(target: DbTarget, schema: str, cfg: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
    out = io.StringIO()
    args = {"tables": f"{schema}.orders", "chunk_rows": 4, "rps": 1000.0, "as_of_replicated": False, "extra": True}
    args.update(kwargs)
    code = run_verify(cfg, services(target, schema), out=out, as_json=True, **args)
    return code, json.loads(out.getvalue())


def full_state(target: DbTarget, schema: str) -> dict[int, tuple[Any, ...]]:
    db = open_db(target)
    try:
        rows = db.fetchall(f"SELECT id, qty, note, price FROM {q(target, schema, 'orders')}")
        db.rollback()
        return {int(r[0]): (int(r[1]), r[2], str(r[3])) for r in rows}
    finally:
        db.close()


# --------------------------------------------------------------------------- verify


def test_verify_reports_missing_different_and_extra_rows(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 11))
        snapshot(target, schema, cfg)
        table = q(target, schema, "orders")
        target_sql(target, f"UPDATE {table} SET note = 'tampered', price = 9.99 WHERE id = 3",
                   f"DELETE FROM {table} WHERE id = 7",
                   f"INSERT INTO {table} (id, qty, note) VALUES (42, 1, 'extra')")
        code, report = verify(target, schema, cfg)
        assert code == ExitCode.RUNTIME_ERROR and not report["ok"]
        result = report["tables"][0]
        assert (result["missing"], result["different"], result["extra"]) == (1, 1, 1)
        assert result["differing_columns"] == {"note": 1, "price": 1}
        assert sorted(result["samples"]) == ["3 (different: note, price)", "42 (extra)", "7 (missing)"]
        assert (result["dsql_rows"], result["target_rows"]) == (10, 10)
        assert result["ranges"]       # the DSQL key ranges of the chunks that differed (19-13)
        db = open_db(target)
        try:
            entry = verify_log.entries(db)[f"{schema}.orders"]
            db.rollback()
        finally:
            db.close()
        assert entry.mismatching and entry.mismatch_detail["missing"] == 1

        # A row changed after the read is not a difference: its watermark is newer than the read.
        future = time.time_ns() + 3600 * 1_000_000_000
        target_sql(target, f"UPDATE {open_db(target).dialect.meta('watermark')} SET ts_ns = {future} "
                           f"WHERE table_key = '{schema}.orders' AND pk = '3'")
        code, report = verify(target, schema, cfg)
        result = report["tables"][0]
        assert (result["missing"], result["different"], result["changed_after_read"]) == (1, 0, 1)
    finally:
        drop(target, schema)


def test_as_of_replicated_waits_past_the_read_not_only_past_t(target: DbTarget,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    """13-3: a row DSQL committed between T and the read is in the read. The wait must cover it.

    Found in the Seoul E2E run: rows a burst committed during a chunk read were reported missing,
    because the chunk waited only for T (read before the read) and re-read the target before
    they arrived."""
    from dsql_fallback_replicator.supervisor import verify as verify_module

    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 4))
        snapshot(target, schema, cfg)
        db = dsql_of(schema)()
        try:
            before_commit = dsql_rows.now_ns(db)
        finally:
            db.close()
        dsql_sql(schema, f'INSERT INTO "{schema}".orders (id, qty, note, price, placed) VALUES (4, 40, \'n4\', 4.25, NULL)')
        db = dsql_of(schema)()
        try:
            committed = dsql_rows.now_ns(db)
        finally:
            db.close()
        real_now = dsql_rows.now_ns
        calls = {"n": 0}

        def now_ns(db: Any) -> int:          # the first read time T predates the insert, the read sees it
            calls["n"] += 1
            return before_commit if calls["n"] == 1 else real_now(db)

        waited: list[int] = []

        def wait(ts_ns: int) -> bool:        # the replicator has passed ts_ns: row 4 arrives once ts_ns >= its commit
            waited.append(ts_ns)
            if ts_ns >= committed:
                target_sql(target, f"INSERT INTO {q(target, schema, 'orders')} (id, qty, note, price, placed) "
                                   "VALUES (4, 40, 'n4', 4.25, NULL)")
            return True

        monkeypatch.setattr(verify_module.dsql_rows, "now_ns", now_ns)
        monkeypatch.setattr(verify_module, "wait_for_canary", lambda *a, **k: wait)
        code, report = verify(target, schema, cfg, as_of_replicated=True, chunk_rows=10)
        result = report["tables"][0]
        assert waited and min(waited) >= committed
        assert code == ExitCode.OK and (result["missing"], result["different"], result["extra"]) == (0, 0, 0), result
    finally:
        drop(target, schema)


def test_verify_prints_a_line_per_table_then_what_to_do(target: DbTarget) -> None:
    """G08: line 1 says what differs, a ✗ row the table, one next:; each table's line is the
    full rendering's (--verbose, and the record)."""
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 6))
        snapshot(target, schema, cfg)
        target_sql(target, f"DELETE FROM {q(target, schema, 'orders')} WHERE id = 2")
        out = io.StringIO()
        code = run_verify(cfg, services(target, schema), tables=f"{schema}.orders", chunk_rows=4, rps=1000.0,
                          as_of_replicated=False, extra=True, out=out)
        lines = out.getvalue().splitlines()
        assert code == ExitCode.RUNTIME_ERROR, lines
        assert lines[0].startswith("done: 1 table differs from DSQL, "), lines
        assert lines[1] == f"  ✗ {schema}.orders  1 row missing on the target", lines
        assert lines[2] == "" and lines[3].startswith("next: [host] ") and "More:" not in out.getvalue()
        assert "dfr admin resync" not in out.getvalue()                  # canonical 4: decide first
        out = io.StringIO()
        run_verify(cfg, services(target, schema), tables=f"{schema}.orders", chunk_rows=4, rps=1000.0,
                   as_of_replicated=False, extra=True, out=out, verbose=True)
        assert any(line.startswith(f"  {schema}.orders  1 missing · 0 different · 0 extra · 5 rows · ")
                   for line in out.getvalue().splitlines()), out.getvalue()
    finally:
        drop(target, schema)


def test_one_row_comparison(target: DbTarget) -> None:
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 4))
        snapshot(target, schema, cfg)
        target_sql(target, f"UPDATE {q(target, schema, 'orders')} SET qty = 0 WHERE id = 2")
        out = io.StringIO()
        code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=["2"], show_values=True,
                              out=out)
        text = out.getvalue()
        assert code == ExitCode.RUNTIME_ERROR
        assert "columns     differ: qty" in text and "watermark   ts_ns" in text and "result      differs" in text
        assert "DSQL→target 20" in text and "target 0" in text
        out = io.StringIO()
        code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=["1"], show_values=False,
                              out=out)
        assert code == ExitCode.OK and "DSQL→target" not in out.getvalue()
        assert out.getvalue() == f"done: {schema}.orders key 1 matches DSQL\n"
        out = io.StringIO()
        code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=["404"], show_values=False,
                              out=out, as_json=True)
        document = json.loads(out.getvalue())
        assert code == ExitCode.OK and (document["in_dsql"], document["in_target"]) == (False, False)
    finally:
        drop(target, schema)


# DSQL reals: 1/3-like values (single 0.33333334, which MySQL's text protocol sends as 0.333333),
# an integer above 2**24, a large one, the smallest normal single, a subnormal, 0.1, NULL and a
# negative zero (MySQL stored the -0.0 replication sent as 0).
RATIOS = {1: "1/3.0", 2: "2/3.0", 3: "-1/3.0", 4: "10/3.0", 5: "16777217", 6: "123456789", 7: "3.3e38",
          8: "1.1754944e-38", 9: "1e-45", 10: "0.1", 11: "NULL", 12: "1e7/3", 13: "'-0'::real"}


def test_verify_compares_a_dsql_real_in_a_mysql_float_at_the_stored_value(target: DbTarget) -> None:
    """MySQL returns a FLOAT as text with six significant digits: verify called the rows of
    value/3 data different (188,045 of 300,000 in a benchmark). It reads the column as a DOUBLE,
    which is the stored single exactly. PostgreSQL's real comes back exactly as it is."""
    from dsql_fallback_replicator.cli import admin_mapping

    schema, cfg = prepare(target)
    mysql = target.engine == "aurora-mysql"
    table = q(target, schema, "orders")
    try:
        dsql_sql(schema, f'ALTER TABLE "{schema}".orders ADD COLUMN ratio real')
        target_sql(target, f"ALTER TABLE {table} ADD COLUMN ratio {'FLOAT' if mysql else 'real'}")
        out = io.StringIO()
        admin_mapping.run_refresh(cfg, services(target, schema), out=out, verbose=True)   # the catalog changes
        assert "column ratio added (float4)" in out.getvalue(), out.getvalue()
        seed_orders(schema, range(1, len(RATIOS) + 1))
        dsql_sql(schema, *(f'UPDATE "{schema}".orders SET ratio = {value} WHERE id = {i}'
                           for i, value in RATIOS.items()))
        snapshot(target, schema, cfg)
        db = open_db(target)
        try:
            stored = db.fetchone(f"SELECT ratio FROM {table} WHERE id = 1")
            db.rollback()
        finally:
            db.close()
        assert stored is not None and stored[0] == (0.333333 if mysql else 0.33333334)   # what verify read before

        code, report = verify(target, schema, cfg)
        result = report["tables"][0]
        assert (result["missing"], result["different"], result["extra"]) == (0, 0, 0), result
        assert code == ExitCode.OK and result["rows_checked"] == len(RATIOS)
        for pk in ("1", "13"):
            out = io.StringIO()
            code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=[pk], show_values=True,
                                  out=out)
            assert code == ExitCode.OK and "all equal" in out.getvalue(), out.getvalue()
        # Shown as compared: the single by its shortest form, not the DOUBLE it was read as.
        assert "DSQL→target -0.0  target -0.0" in out.getvalue(), out.getvalue()
        out = io.StringIO()
        code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=["1"], show_values=True,
                              out=out, as_json=True)
        values = {v["column"]: v for v in json.loads(out.getvalue())["values"]}
        assert code == ExitCode.OK and values["ratio"] == {"column": "ratio", "expected": "0.33333334",
                                                           "target": "0.33333334"}, values

        # The next single after 1/3's: the same six-digit text, but a different value.
        target_sql(target, f"UPDATE {table} SET ratio = 0.33333337 WHERE id = 1")
        code, report = verify(target, schema, cfg)
        result = report["tables"][0]
        assert code == ExitCode.RUNTIME_ERROR and result["samples"] == ["1 (different: ratio)"], result
        out = io.StringIO()
        code = run_verify_row(cfg, services(target, schema), table=f"{schema}.orders", pk=["1"], show_values=False,
                              out=out)
        assert code == ExitCode.RUNTIME_ERROR and "  ✗ column ratio differs" in out.getvalue(), out.getvalue()
    finally:
        drop(target, schema)


def test_run_verifies_tables_after_catching_up(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """19-11, 19-12, 12-9: the first round starts once replication is current and records last-known-good."""
    schema, cfg = prepare(target)
    try:
        seed_orders(schema, range(1, 6))
        snapshot(target, schema, cfg)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)), standin=dsql_of(schema))

        def done() -> bool:
            doc = status_doc(target)
            return doc is not None and (doc.get("verify") or {}).get("verified", 0) >= 3

        code, error, logs = run_with(cfg, make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST), done,
                                     timeout=60)
        assert error is None and code == ExitCode.OK, logs[-3000:]
        assert '"msg": "verification round started"' in logs
        doc = status_doc(target)
        assert doc is not None and doc["verify"]["verified"] == 3 and doc["verify"]["tables"] == 3
        assert doc["verify"]["oldest_last_match_at"] is not None
    finally:
        drop(target, schema)


def test_run_verifies_in_a_child_process(target: DbTarget, monkeypatch: pytest.MonkeyPatch) -> None:
    """D69: with verify.isolation: process the rounds run in a child of run, which opens its own
    connections, gets the mapping from run and reports state and log events back to it."""
    import os

    from .conftest import PASSWORD_ENV

    schema, cfg = prepare(target)
    try:
        cfg = cfg.model_copy(update={"verify": cfg.verify.model_copy(update={"isolation": "process"})})
        monkeypatch.setenv(PASSWORD_ENV, target.password)     # the child resolves credentials itself
        seed_orders(schema, range(1, 6))
        snapshot(target, schema, cfg)
        kinesis = FakeKinesis(1, created_at=KINESIS_CREATED)
        dsql = FakeDsql(on_write=lambda seq, moment: kinesis.put(canary_payload(seq, moment)), standin=dsql_of(schema))
        services = make_services(target, kinesis=kinesis, dsql=dsql, job_intervals=FAST)
        services.verify_dsql_factory = dsql_of(schema).for_config      # type: ignore[attr-defined]

        def done() -> bool:
            doc = status_doc(target)
            return doc is not None and (doc.get("verify") or {}).get("verified", 0) >= 3

        code, error, logs = run_with(cfg, services, done, timeout=90)
        assert error is None and code == ExitCode.OK, logs[-3000:]
        doc = status_doc(target)
        assert doc is not None and doc["verify"]["verified"] == 3 and doc["verify"]["mismatching"] == 0
        process = doc["verify"]["process"]
        assert process["pid"] not in (None, os.getpid()) and process["restarts"] == 0
        assert '"msg": "continuous verification process started"' in logs
        assert '"msg": "verification round started"' in logs and '"process": "verify"' in logs
    finally:
        drop(target, schema)
