# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Local A/B for verify.isolation (D69): how fast run applies a CDC backlog while continuous
verification compares a large table at the same time. Uses the integration-test harness: a local
PostgreSQL is the target and plays DSQL (DFR_TEST_PG_DSN, see dev/compose.yaml); Kinesis is faked.
Its _dfr_meta is dropped first: use a disposable database.

    uv run python bench/verify_isolation_ab.py off|thread|process [ROWS_TO_VERIFY]

Prints one JSON line: seconds until the backlog was applied, rows/s, CPU of run and of the child.
Measured 2026-11-07 (4 shards, 40k records, 300k rows verified, mean of 3): off 9,630 rows/s,
thread 7,930, process 9,280.
"""
import json, os, sys, time
from pathlib import Path
REPO = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, REPO)
from tests.integration.conftest import FakeDsql, KINESIS_CREATED, PASSWORD_ENV, _parse, make_services, open_db
from tests.integration.test_run_replication import drop, dsql_of, prepare
from tests.integration.test_supervisor_run import FAST, canary_payload, run_with
from tests.unit.cdc_records import change
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis



def main() -> None:
    mode = sys.argv[1]
    N_BIG, M, SHARDS = int(sys.argv[2]) if len(sys.argv) > 2 else 300_000, 40_000, 4
    target = _parse("DFR_TEST_PG_DSN", "aurora-postgresql")
    os.environ[PASSWORD_ENV] = target.password
    r = open_db(target); r.execute("DROP SCHEMA IF EXISTS _dfr_meta CASCADE"); r.commit(); r.close()   # disposable local DB
    schema, cfg = prepare(target)
    seed = f"INSERT INTO \"{schema}\".orders SELECT g, g, md5(g::text), g % 1000 + 0.25, NULL FROM generate_series(1, {N_BIG}) g"
    d = dsql_of(schema)(); d.execute(seed); d.commit(); d.close()
    t = open_db(target); t.execute(seed); t.commit(); t.close()
    kin = FakeKinesis(SHARDS, created_at=KINESIS_CREATED)
    shards, base = kin.open_shard_ids(), time.time_ns()
    for i in range(1, M + 1):
        row = {"id": i, "qty": -i, "note": f"bench{i}", "price": "1.25", "placed": None}
        kin.put(change(f"{schema}.orders", "u", row, base + i * 1000, tx=f"t{i}", record_id=f"r{i}"), shards[i % SHARDS])
    cfg = cfg.model_copy(update={
        "verify": cfg.verify.model_copy(update={"enabled": mode != "off", "isolation": "process" if mode == "process" else "thread",
                                                "chunk_rows": 10000, "source_rps": 1000}),
        "concurrency": cfg.concurrency.model_copy(update={"workers": SHARDS})})
    fake = FakeDsql(on_write=lambda seq, moment: kin.put(canary_payload(seq, moment)), standin=dsql_of(schema))
    services = make_services(target, kinesis=kin, dsql=fake, job_intervals=FAST)
    services.verify_dsql_factory = dsql_of(schema).for_config
    probe = open_db(target)

    def done() -> bool:
        # Each shard applies its records in order: its last record applied means all of them are.
        n = probe.fetchone(f"SELECT count(*) FROM \"{schema}\".orders WHERE id > {M - SHARDS} AND qty < 0")[0]
        probe.rollback()
        if n >= SHARDS and "applied" not in marks:
            marks["applied"] = time.monotonic()
        return n >= SHARDS

    import resource
    u0 = resource.getrusage(resource.RUSAGE_SELF); c0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    marks: dict[str, float] = {}
    t0 = time.monotonic()
    code, err, logs = run_with(cfg, services, done, timeout=900)
    elapsed = marks.get("applied", time.monotonic()) - t0      # until applied, not until run has stopped
    u1 = resource.getrusage(resource.RUSAGE_SELF); c1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu_self = (u1.ru_utime + u1.ru_stime) - (u0.ru_utime + u0.ru_stime)
    cpu_child = (c1.ru_utime + c1.ru_stime) - (c0.ru_utime + c0.ru_stime)
    probe.close()
    print(json.dumps({"mode": mode, "records": M, "seconds": round(elapsed, 1), "rows_per_s": round(M / elapsed), "cpu_run_process": round(cpu_self / elapsed, 2), "cpu_verify_child": round(cpu_child / elapsed, 2),
                      "verify_rounds_started": logs.count("verification round started"), "code": code,
                      "error": str(err)[:200] if err else None}))
    drop(target, schema)


if __name__ == "__main__":   # spawn re-imports this module in the verification process
    main()
