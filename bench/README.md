# Benchmarks

These numbers help you choose an instance size and `concurrency.*` settings. They are reference
measurements, not targets (requirement 9-8): the replicator only has to keep up with the rate at
which DSQL produces changes.

## `bench_apply.py`

Measures the replicator's apply path: parsing, decoding, last-writer-wins watermark upserts and row
writes on a real target, with the configured workers and batch size. The records come from an
in-memory Kinesis stream, so Kinesis read limits (2 MiB/s and five `GetRecords` calls per second
per shard) and the network to Kinesis are not part of the result. At the end the script checks
that the target holds exactly the newest change of every key; a fast but wrong run fails.

The workload: one table with 7 columns (bigint key, bigint, `numeric(12,2)`, `varchar(16)`, a
200-byte `varchar`, `timestamptz` / `DATETIME(6)`, boolean), transactions of 1 to 3 records,
20,000 keys so that most records update an existing key, 5% deletes, records spread at random
over 4 shards.

The script creates its own `_dfr_meta`. Run it against a disposable database or cluster only.
It refuses a target that already has `_dfr_meta` unless you pass `--drop-existing-meta`.

```bash
# PostgreSQL: a database of its own keeps _dfr_meta apart
uv run python bench/bench_apply.py --target-dsn 'postgresql://user:pass@host:5432/dfr_bench'
# MySQL: _dfr_meta is per instance, so use a disposable cluster
uv run python bench/bench_apply.py --target-dsn 'mysql://user:pass@host:3306/' --max-records 200000
# try other settings
uv run python bench/bench_apply.py --target-dsn ... --workers 8 --batch-rows 1000 --shards 8 --json
```

`max_rss_mib` includes the generated records held in memory by the benchmark itself, so it is
higher than the replicator alone would use.

## `verify_isolation_ab.py`

How much continuous verification takes from apply: the same backlog applied with verification
off, in a thread of the replicator, and in its own process (`verify.isolation`), while a large
table is compared. Local PostgreSQL only (`DFR_TEST_PG_DSN`, the integration-test harness).

```bash
for m in off thread process; do uv run python bench/verify_isolation_ab.py $m; done
```

## Results

| Date | Where | Target | Records | Settings | Records/s | Correct |
|---|---|---|---|---|---|---|
| 2026-11-04 | MacBook (Apple silicon, 12 CPUs), local containers (Finch) | PostgreSQL 16 | 100,000 | 4 shards, 4 workers, batch 500 | 4,984 | yes |
| 2026-11-04 | same | MySQL 8.0.46 | 100,000 | 4 shards, 4 workers, batch 500 | 4,278 | yes |
| 2026-11-07 | MacBook, local PostgreSQL 16, before / after the pipelined batch (`$n` placeholders) | PostgreSQL 16 | 100,000 | 4 shards, 4 workers, batch 500 | 6,900 / 10,980 | yes |
| 2026-11-07 | same, before / after the pipelined batch | MySQL 8.0 | 100,000 | 4 shards, 4 workers, batch 500 | 5,090 / 5,000 | yes |
| 2026-11-07 | MacBook, local PostgreSQL 16 (`verify_isolation_ab.py`) | PostgreSQL 16 | 40,000 + 300k rows verified | 4 shards; verify off / thread / process | 9,630 / 7,930 / 9,280 | yes |
| 2026-11-06 | Seoul: t4g.medium host, Aurora MySQL clone | Aurora MySQL 3.10 | 768k backlog | 8 shards; clone r7g.large / t4g.medium (drain 319 s / 383 s) | 2,409 / 2,006 | yes |
| 2026-11-07 | Seoul: t4g.medium host, Aurora PostgreSQL clone r7g.large | Aurora PostgreSQL 17.11 | 750k backlog | 8 shards, 8 workers; verify thread / process / off | 1,333 / 1,723 / 1,942 | yes |
| 2026-11-07 | same, after the pipelined batch, on-demand Kinesis | Aurora PostgreSQL 17.11 | 748k / 738k backlog | 8 workers; verify process / off (drain 249 s each, peak 3,800 rows/s) | 3,005 / 2,964 | yes |
| 2026-11-10 | Seoul, after the statement-size, lock-order and hold-retry fixes; verify process; clone r7g.large; median rows_1m while behind (drain average) | Aurora PostgreSQL 17.11 | 757k / 761k / 837k backlog | t4g.medium: 4 workers / 1 worker; c7g.large: 4 workers (peak minute 5,313) | 3,729 / 2,265 / 4,185 avg (3,030 / 2,069 / 4,185) | yes |
| 2026-11-11 | Seoul, c7g.large host, after the per-record CPU work (column plans, ledger literals, MySQL statements via cmd_query with repeated values converted once); verify process; drain average (peak minute) | Aurora PostgreSQL 17.11 | 805k / 791k backlog | 4 workers, batch 500 | 6,196 / 6,036 (6,695 / 6,605) | yes |
| 2026-11-11 | same | Aurora MySQL 3.10 (8.0.42) | 738k / 741k backlog | 4 workers, batch 500 (main process at 60% CPU: no longer CPU-bound) | 3,744 / 3,740 (5,148 / 5,065) | yes |
| 2026-11-10 | same | Aurora MySQL 3.10 (8.0.42) | 718k–784k backlog each | t4g.medium, 4 workers: batch 500 / 1,000 / 2,000; 1 worker; c7g.large, 4 workers: batch 500 / 1,000 | 2,861 / 2,610 / 2,415 / 2,015; 3,978 / 3,574 (2,342 / 2,252 / 2,325 / 1,888; 3,092 / 3,124) | yes |

The laptop rows show only that the path works end to end; a container on the same machine has no
network latency and a different storage engine than Aurora. The Seoul rows are the measurements
that matter: an EC2 host next to an Aurora clone in the same Region, the real CDC stream.

The 2026-11-11 runs (c7g.large, after the per-record CPU work) against the same host on
2026-11-10: PostgreSQL +44–48% drain average (4,185 to 6,036–6,196 records/s), MySQL +21% (3,092
to 3,740). Under the 11-minute special-case load (~2,670 rows/s) both kept up live, where
t4g.medium had fallen 4–5 minutes behind. MySQL's main process now sits at 60% CPU: the next
limit is elsewhere (watermark row locks on hot keys, round trips).

What the 2026-11-10 runs show: the replicator host's CPU is the limit (its main process at 87–100%,
the verify process beside it). c7g.large applies 32–41% more than t4g.medium; prefer a
non-burstable host. More workers help on AWS (4 against 1: +65% PostgreSQL, +42% MySQL: each
batch waits for round trips to Aurora), unlike the laptop. Larger MySQL batches do not: 1,000 and
2,000 rows were 9–16% slower than the default 500 on both host types (the laptop showed +25%:
there the bottleneck was watermark locks, on AWS it is the host CPU), so `batch_rows` stays 500.
