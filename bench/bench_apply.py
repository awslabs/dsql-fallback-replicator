# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reference throughput of the apply path (requirement 9-8). A measurement, not a target.

Generates synthetic DSQL CDC records for one table, puts them in an in-memory Kinesis stream
(``FakeKinesis``) and runs the real ``run`` against a real target until every record is
applied. Then it checks that the target holds exactly the newest change of every key, so a
fast but wrong run fails the benchmark.

What it measures: parsing, decoding, LWW watermark upserts and row writes on the target, with
the configured workers and batch size. What it leaves out: Kinesis read limits (2 MiB/s and
five GetRecords calls per second per shard) and network latency to Kinesis, the canary and
continuous verification (both off here; verify_isolation_ab.py measures what verification costs).

The run uses its own _dfr_meta. It refuses a target that already has one unless
--drop-existing-meta is given: use a disposable database or cluster, never a target that a
real replicator writes to.

    uv run python bench/bench_apply.py --target-dsn postgresql://user:pass@host:5432/benchdb
    uv run python bench/bench_apply.py --target-dsn mysql://user:pass@host:3306/ --max-records 200000
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import platform
import random
import resource
import sys
import tempfile
import threading
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional
from urllib.parse import unquote, urlsplit

from dsql_fallback_replicator.cli.init_cmd import record_outcome
from dsql_fallback_replicator.cli.run_cmd import run_replicator
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import checkpoint, schema, stream_identity
from dsql_fallback_replicator.record.decode import dump_json
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import CdcStreamInfo, KinesisStreamInfo
from dsql_fallback_replicator.source.dsql_catalog import ENGINE as DSQL_ENGINE
from dsql_fallback_replicator.source.fake_kinesis import FakeKinesis
from dsql_fallback_replicator.supervisor.catalog_refresh import KNOWN_TABLES
from dsql_fallback_replicator.target.catalog import (CatalogSnapshot, ColumnInfo, TableInfo, collect_target_catalog,
                                                     now_utc, save_catalog)
from dsql_fallback_replicator.target.credentials import CredentialResolver
from dsql_fallback_replicator.target.db import TargetDb

SCHEMA = "dfr_bench"
TABLE = "events"
CLUSTER_ID = "benchbenchbenchbenchbenchb"
KINESIS_ARN = "arn:aws:kinesis:us-east-1:111122223333:stream/dfr-bench"
PASSWORD_ENV = "DFR_BENCH_PASSWORD"
LOOPBACK = {"127.0.0.1", "localhost", "::1"}


class BenchAws:
    """The two AWS reads run makes, answered locally."""

    def __init__(self, created_at: datetime) -> None:
        self.created_at = created_at

    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        return KinesisStreamInfo(arn=arn, status="ACTIVE", created_at=self.created_at, retention_hours=168,
                                 max_record_size_kib=10240, consumers=0)

    def cdc_stream(self, cluster_id: str, stream_id: str) -> CdcStreamInfo:
        return CdcStreamInfo(cluster_id=cluster_id, stream_id=stream_id, status="ACTIVE", kinesis_arn=KINESIS_ARN)


def _no_dsql(cfg: ReplicatorConfig) -> TargetDb:
    raise ConnectionError("no DSQL in the benchmark; the cached catalog is used")


def config(dsn: str, args: argparse.Namespace) -> ReplicatorConfig:
    url = urlsplit(dsn)
    engine = "aurora-mysql" if url.scheme.startswith("mysql") else "aurora-postgresql"
    host = url.hostname or "127.0.0.1"
    os.environ[PASSWORD_ENV] = unquote(url.password or "")
    target: dict[str, Any] = {
        "engine": engine, "host": host, "port": url.port,
        "tls": "disable" if host in LOOPBACK and engine == "aurora-postgresql" else "require",
        "credentials": {"username": unquote(url.username or ""), "password_env": PASSWORD_ENV},
    }
    if engine == "aurora-postgresql":
        target["database"] = (url.path or "/").lstrip("/") or "postgres"
    return ReplicatorConfig.model_validate({
        # A DSQL stream id's shape: run refuses a recorded one of another (stream_identity.STREAM_ID).
        "source": {"cluster_id": CLUSTER_ID, "cdc_stream_id": "benchstream000000000000000",
                   "kinesis_stream_arn": KINESIS_ARN},
        "target": target,
        "concurrency": {"workers": args.workers, "batch_rows": args.batch_rows},
        "observability": {"cloudwatch_enabled": False, "log_level": "WARNING"},
        "verify": {"enabled": False},
        "evidence": {"canary": False},
    })


# --------------------------------------------------------------------------- target and catalog


def target_ddl(engine: str) -> list[str]:
    if engine == "aurora-mysql":
        return [f"DROP DATABASE IF EXISTS `{SCHEMA}`", f"CREATE DATABASE `{SCHEMA}`",
                f"CREATE TABLE `{SCHEMA}`.`{TABLE}` (id BIGINT PRIMARY KEY, account BIGINT NOT NULL, "
                "amount DECIMAL(12,2) NOT NULL, status VARCHAR(16) NOT NULL, payload VARCHAR(2000), "
                "created DATETIME(6) NOT NULL, flagged TINYINT(1) NOT NULL) CHARACTER SET utf8mb4"]
    return [f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE', f'CREATE SCHEMA "{SCHEMA}"',
            f'CREATE TABLE "{SCHEMA}"."{TABLE}" (id bigint PRIMARY KEY, account bigint NOT NULL, '
            "amount numeric(12,2) NOT NULL, status varchar(16) NOT NULL, payload varchar(2000), "
            "created timestamptz NOT NULL, flagged boolean NOT NULL)"]


def dsql_catalog() -> CatalogSnapshot:
    def col(name: str, type_name: str, full: str, nullable: bool = False, **extra: Any) -> ColumnInfo:
        return ColumnInfo(name=name, ordinal=0, type=type_name, full_type=full, nullable=nullable, **extra)

    columns = [col("id", "int8", "bigint"), col("account", "int8", "bigint"),
               col("amount", "numeric", "numeric(12,2)", numeric_precision=12, numeric_scale=2),
               col("status", "varchar", "character varying(16)", char_max_length=16),
               col("payload", "varchar", "character varying(2000)", nullable=True, char_max_length=2000),
               col("created", "timestamptz", "timestamp with time zone"), col("flagged", "bool", "boolean")]
    ordered = tuple(replace(c, ordinal=i + 1) for i, c in enumerate(columns))
    table = TableInfo(schema=SCHEMA, name=TABLE, columns=ordered, pk=("id",))
    return CatalogSnapshot(side="dsql", engine=DSQL_ENGINE, tables={table.key: table}, taken_at=now_utc(),
                           server={"cluster_id": CLUSTER_ID, KNOWN_TABLES: [table.key]})


def prepare(cfg: ReplicatorConfig, services: Services, kinesis: FakeKinesis, drop_meta: bool) -> None:
    db = services.open_target(cfg)
    try:
        if schema.schema_version(db) > 0:
            db.rollback()
            if not drop_meta:
                sys.exit("this target already has _dfr_meta; use a disposable database or pass --drop-existing-meta")
            db.execute("DROP DATABASE `_dfr_meta`" if db.dialect.is_mysql else 'DROP SCHEMA "_dfr_meta" CASCADE')
            db.commit()
        for statement in target_ddl(cfg.target.engine):
            db.execute(statement)
        db.commit()
        schema.migrate(db)
        save_catalog(db, dsql_catalog())
        save_catalog(db, collect_target_catalog(db, [SCHEMA]))
        db.commit()
        info = services.aws.kinesis_stream(KINESIS_ARN)
        stream_identity.record_identity(db, stream_identity.expected_identity(cfg, info))
        checkpoint.ensure_shards(db, kinesis.list_shards())
        record_outcome(db, passed=True, started=False)    # stands in for init's checks (design D47)
    finally:
        db.close()


# --------------------------------------------------------------------------- records


def records(args: argparse.Namespace, rng: random.Random) -> tuple[list[bytes], dict[int, Optional[tuple[Any, ...]]]]:
    """CDC records in commit order, and the newest state of every key (None: deleted)."""
    out: list[bytes] = []
    expected: dict[int, Optional[tuple[Any, ...]]] = {}
    ts = 1_790_000_000_000_000_000
    filler = "x" * args.payload_bytes
    tx = 0
    while len(out) < args.records:
        tx += 1
        ts += rng.randrange(1_000, 1_000_000)
        size = min(rng.randint(1, args.tx_size), args.records - len(out))
        keys = rng.sample(range(1, args.keys + 1), k=size)
        for i, key in enumerate(keys):
            delete = key in expected and expected[key] is not None and rng.random() < args.delete_ratio
            source = {"version": "1.1", "ts_ms": ts // 1_000_000, "ts_ns": ts, "txId": f"t{tx}", "schema": SCHEMA,
                      "table": TABLE, "db": "postgres", "cluster": CLUSTER_ID}
            if delete:
                row = None
                image: dict[str, Any] = {"id": key}
                expected[key] = None
            else:
                amount = Decimal(rng.randrange(0, 10_000_000)) / 100
                row = (rng.randrange(1, 10_000), amount, rng.choice(["new", "paid", "shipped"]),
                       filler, ts // 1000, rng.random() < 0.1)
                image = {"id": key, "account": row[0], "amount": str(row[1]), "status": row[2], "payload": row[3],
                         "created": row[4], "flagged": row[5]}
                expected[key] = row
            document = {"type": "full", "op": "d" if delete else "u", "before": image if delete else None,
                        "after": None if delete else image, "source": source, "ts_ms": ts // 1_000_000, "ts_ns": ts,
                        "transaction": {"total_records": size, "record_id": f"t{tx}-{i}"}}
            out.append(dump_json(document).encode("utf-8"))
    return out, expected


# --------------------------------------------------------------------------- run and check


def caught_up(services: Services, cfg: ReplicatorConfig, last: dict[str, str]) -> bool:
    db = services.open_target(cfg)
    try:
        progress = checkpoint.load_progress(db)
        db.rollback()
    finally:
        db.close()
    return all(progress.get(shard) is not None and progress[shard].sequence_number is not None
               and int(progress[shard].sequence_number or 0) >= int(seq) for shard, seq in last.items())


def check(services: Services, cfg: ReplicatorConfig, expected: dict[int, Optional[tuple[Any, ...]]]) -> list[str]:
    db = services.open_target(cfg)
    try:
        q = db.dialect.ident
        rows = db.fetchall(f"SELECT id, account, amount, status FROM {q(SCHEMA)}.{q(TABLE)}")
        db.rollback()
    finally:
        db.close()
    found = {int(r[0]): (int(r[1]), Decimal(r[2]), str(r[3])) for r in rows}
    wanted = {k: (v[0], v[1], v[2]) for k, v in expected.items() if v is not None}
    problems = []
    if set(found) != set(wanted):
        problems.append(f"{len(set(wanted) - set(found))} key(s) missing, {len(set(found) - set(wanted))} extra")
    wrong = [k for k in set(found) & set(wanted) if found[k] != wanted[k]]
    if wrong:
        problems.append(f"{len(wrong)} key(s) hold an older value, e.g. id {sorted(wrong)[0]}")
    return problems


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--target-dsn", required=True, help="postgresql://user:pass@host:port/db or mysql://...")
    parser.add_argument("--max-records", type=int, default=100_000)
    parser.add_argument("--keys", type=int, default=20_000, help="Distinct primary keys (updates hit them again).")
    parser.add_argument("--shards", type=int, default=4)
    parser.add_argument("--workers", type=int, default=4, help="concurrency.workers (default as in the config).")
    parser.add_argument("--batch-rows", type=int, default=500, help="concurrency.batch_rows (default as in the config).")
    parser.add_argument("--tx-size", type=int, default=3, help="Most records per transaction.")
    parser.add_argument("--delete-ratio", type=float, default=0.05)
    parser.add_argument("--payload-bytes", type=int, default=200)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=1800)
    parser.add_argument("--drop-existing-meta", action="store_true",
                        help="Drop an existing _dfr_meta first. Only on a disposable target.")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    cfg = config(args.target_dsn, args)
    created = datetime.now(timezone.utc) - timedelta(hours=1)
    kinesis = FakeKinesis(args.shards, stream_arn=KINESIS_ARN, created_at=created)
    services = Services(aws=BenchAws(created), resolver=CredentialResolver(), kinesis_factory=lambda c: kinesis,
                        dsql_factory=_no_dsql, idle_sleep=0.05, state_dir=Path(tempfile.mkdtemp(prefix="dfr-bench-")),
                        metrics_factory=lambda c: None, notifier_factory=lambda c: None)
    prepare(cfg, services, kinesis, args.drop_existing_meta)
    rng = random.Random(args.seed)
    payloads, expected = records(args, rng)
    last: dict[str, str] = {}
    shards = kinesis.shard_ids
    for payload in payloads:
        shard = rng.choice(shards)                                  # DSQL partition keys are random
        last[shard] = kinesis.put(payload, shard).sequence_number

    stop = threading.Event()
    outcome: dict[str, Any] = {}
    log = configure_logging("WARNING", io.StringIO())

    def body() -> None:
        try:
            outcome["code"] = run_replicator(cfg, services, stop=stop, log=log)
        except BaseException as exc:  # noqa: BLE001 - reported below
            outcome["error"] = exc

    started = time.monotonic()
    thread = threading.Thread(target=body, name="bench-run")
    thread.start()
    while thread.is_alive() and time.monotonic() - started < args.timeout:
        if caught_up(services, cfg, last):
            break
        time.sleep(0.2)
    elapsed = time.monotonic() - started
    stop.set()
    thread.join(60)
    if "error" in outcome:
        print(f"run failed: {outcome['error']!r}", file=sys.stderr)
        return 1
    problems = check(services, cfg, expected) if caught_up(services, cfg, last) else ["did not finish in time"]
    result = {
        "engine": cfg.target.engine, "host": cfg.target.host, "records": len(payloads), "keys": args.keys,
        "shards": args.shards, "workers": args.workers, "batch_rows": args.batch_rows, "tx_size": args.tx_size,
        "payload_bytes": args.payload_bytes, "seconds": round(elapsed, 2),
        "records_per_second": round(len(payloads) / elapsed, 1) if elapsed else None,
        "max_rss_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024 * 1024 if sys.platform
                                                                                 == "darwin" else 1024), 1),
        "python": platform.python_version(), "machine": f"{platform.system()} {platform.machine()}",
        "cpus": os.cpu_count(), "correct": not problems, "problems": problems,
    }
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"{result['records']:,} records ({args.keys:,} keys, {args.shards} shards, {args.workers} workers, "
              f"batch {args.batch_rows}) into {result['engine']} at {result['host']}: {result['seconds']} s, "
              f"{result['records_per_second']:,} records/s, max RSS {result['max_rss_mib']} MiB, "
              + ("target correct" if not problems else "TARGET WRONG: " + "; ".join(problems)))
    logging.shutdown()
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
