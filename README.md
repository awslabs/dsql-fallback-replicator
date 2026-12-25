# dsql-fallback-replicator

dsql-fallback-replicator (`dfr`): continuous one-way replication from **Aurora DSQL** to **Aurora MySQL**
or **Aurora PostgreSQL** (or RDS for MySQL / PostgreSQL), driven by DSQL's change data capture (CDC) stream.

> [!IMPORTANT]
> This is an open-source project, not an AWS service, and it is not supported through AWS Support.
> It is provided as is under the Apache License 2.0. Before you use it in a production migration,
> review and test it in your own environment, including a rollback dry run
> (`dfr rollback --dry-run`), and work with your security and legal teams to meet your
> organization's security, regulatory and compliance requirements.

```
application ──writes──▶ Aurora DSQL ──CDC stream──▶ Kinesis (dedicated)
                                                              │
                                                              ▼
            clone of the original Aurora ◀──applies── replicator (EC2)
```

## Why

**A way back after moving to DSQL.** The replicator was built for applications that migrate from
Aurora to Aurora DSQL. From the cut over on, it copies every change made in DSQL to a clone of
the original Aurora cluster. If DSQL fails the application, the application returns to Aurora
**with the data it wrote in DSQL**, and the replicator tells you beforehand how much a rollback
right now could lose.

**A continuous copy of DSQL in Aurora.** Nothing in it needs a migration: the same replication
keeps any Aurora MySQL or PostgreSQL database in step with DSQL, for example a reporting copy or
a copy in MySQL. You create the target's tables, and the replicator loads the current rows while
the changes flow ([runbook](docs/runbook.md#using-it-as-a-continuous-replica)).

## Migrating to DSQL first

The replicator starts where a migration ends; it does not migrate anything itself. To move
an RDS or Aurora MySQL or PostgreSQL database to Aurora DSQL, see the
**[Aurora DSQL Migration Toolkit](https://github.com/awslabs/dsql-migration-toolkit)**: an
open-source web tool that assesses the schema, converts it, loads the data, optionally keeps it
in sync (CDC) until the cut over, and validates the result.

```
before the cut over:  Aurora ──dsql-migration-toolkit──▶ Aurora DSQL
after the cut over:   Aurora DSQL ──dsql-fallback-replicator──▶ clone of Aurora
```

The replicator works with any migration tool. Whichever you use, stop its CDC on the cut over
day, before the clone is made
([getting started, step 4](docs/getting-started.md#step-4-stop-the-old-writes-and-the-forward-cdc)).

## How it works

- **It replays DSQL's changes.** One service on EC2, run by systemd, reads the DSQL CDC stream
  from a dedicated Kinesis data stream and applies each change to the target, converting the
  values for MySQL or PostgreSQL.
- **It survives stops without losing or doubling a change.** Its position lives in a
  `_dfr_meta` schema in the target and commits in the same transaction as the data, so after any
  stop it resumes where the target is. Each row keeps the DSQL commit time of its last change
  (last-writer-wins), so records that arrive out of order or twice do no harm. A record that
  cannot be applied goes to a dead-letter queue and replication goes on, until 10 are pending or,
  with 1,000 or more records in the last hour, more than 0.1% of them went there
  (`policy.dlq_threshold`): then replication stops.
- **It proves the copy.** While DSQL is healthy, every table is compared with DSQL row by row
  (hourly by default). Differences are listed, with where they come from.
- **It measures what you could lose.** A canary row written to DSQL every 10 seconds measures the
  replication lag end to end. `dfr status` turns lag, verification and everything not applied yet
  into one verdict, with what to do for each reason.
- **The rollback is one command.** `dfr rollback` checks everything once more and, in a terminal,
  asks for the reason and for the word `rollback`; then it freezes replication, moves sequences
  and AUTO_INCREMENT past the replicated keys, restores the MySQL triggers it set aside, and
  leaves the target ready for the application. `dfr rollback --dry-run` is its dry run: every
  check and the plan, recorded, with nothing else changed.
- **For the way back, the target is a clone of the original.** Taken on the cut over day
  (copy-on-write; on RDS a point-in-time restore), so the original cluster stays exactly as it
  was: a second way back.
  Or replicate into a database that exists now (`target.existing`), with no clone: dfr changes
  none of its settings, and the teardown never deletes it.

## Before you rely on it

- **The CDC stream captures only what is committed after it is `ACTIVE`.** Create it before the
  target is cloned or loaded.
- **Nothing may replicate the target back into DSQL.** A migration's own replication from Aurora
  to DSQL must be finished and stopped first, or the two directions undo each other's changes.
- **The Kinesis retention is the downtime budget.** While the target or the replicator is down,
  changes wait in Kinesis (168 hours by default); a longer stop loses those that expire, and nothing
  alerts you when the host is lost or the process is killed
  ([known limitations](docs/runbook.md#known-limitations)).
- **A replicator writes into one PostgreSQL database, and a DSQL cluster takes at most 5** (one CDC
  stream each, DSQL's limit per cluster).
- **The target is the replicator's.** Other clients may read it but not write the replicated
  tables. Readers see each row converge, not whole transactions: a transaction in flight can be
  partly applied, and foreign keys are not enforced while replicating.
- **Schema changes are not replicated** (change both sides by hand), and tables need a primary
  key; a key that became a UUID in the migration needs a UUID key on the target too. Type
  conversions that are not exact, and the other limits, are in the
  [runbook](docs/runbook.md#known-limitations).

## Requirements

| Item | Requirement |
|---|---|
| Source | an Aurora DSQL cluster and admin access to it |
| Target | Aurora MySQL 3.x+ or Aurora PostgreSQL 15+, or RDS for MySQL 8.0.23+ / PostgreSQL 15+, in the same account and Region (a [continuous replica](docs/runbook.md#using-it-as-a-continuous-replica) may be elsewhere) |
| Host | an EC2 instance (Amazon Linux 2023, 2 vCPUs or more) with an instance role, managed by Session Manager, reaching the target, the AWS APIs, and github.com and PyPI (or your mirror) for the installation |
| Admin shell | AWS CloudShell or a workstation with the AWS CLI v2, `base64 --decode` and `gunzip`, for the AWS resources the host may not create: it gets each script from the host through Session Manager. Its IAM policy: `dfr setup admin-policy` on the host prints it, every resource named ([runbook](docs/runbook.md#the-admin-shells-policy)) |
| Database accounts | none to create for a clone: the DSQL `admin` role and the original's admin user secret (dedicated least-privilege accounts are an option). A database that exists now (`target.existing`) needs a dedicated account (`dfr setup sql` prints its grants) |

## Getting started

On the host, clone the repository:

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

Then install (for an Aurora MySQL target, add `--with-mysql-client` for the MariaDB client):

```bash
sudo sh ~/dfr/deploy/install.sh
```

It ends with the next step, `dfr configure`. From there, follow
**[docs/getting-started.md](docs/getting-started.md#step-2-write-the-configuration-host)**
([한국어](docs/getting-started.ko.md)): the configuration from a few questions, the AWS
resources (the admin shell gets each script from the host and runs it), the cut over day,
day-to-day checks, the rollback and taking it down. The [runbook](docs/runbook.md) is the reference:
every `status` reason, recovery, upgrades, the continuous replica, IAM and database accounts, and
the known limitations. [deploy/](deploy/) holds the install script, the `dfr` command and the
systemd unit, and [examples/config.yaml](examples/config.yaml) explains every setting
(`dfr configure --example`).

## Common commands

On the host every command goes through `dfr` (the account needs full sudo with SETENV:
[runbook](docs/runbook.md#access-and-sudo)). `dfr` alone says what to do next, and a command that
cannot be undone shows what it changes and asks for a word first:

```text
dfr                       # what to do next on this host; changes nothing
dfr status                # is replication current, does every table match DSQL?
dfr check                 # would replication start now, and what would stop it
dfr start                 # prepare the target if needed, check, then start replication
dfr rollback --dry-run    # the rollback dry run: would it go ahead now? recorded
dfr rollback              # roll back: what it changes, then the reason and the word
dfr teardown              # take the fallback down, host first (then the admin shell)
```

Every command, by task: [Commands at a glance](docs/getting-started.md#commands-at-a-glance).
`status`'s options (`--watch`, `--wait`, `--verbose`): [Reading status](docs/runbook.md#reading-status).

## Validation

Validated end to end on AWS with Aurora MySQL and Aurora PostgreSQL clones as
targets: real CDC, special cases (UNIQUE swaps, primary key moves, poison records, 1 MiB rows,
type edge cases), restarts, resharding, continuous verification and the rollback; RDS targets
and a database that exists now (`target.existing`) not yet. A c7g.large host applied about
6,100 changed rows per second into Aurora PostgreSQL and 3,700 into Aurora MySQL (drain
averages). Measurements: [bench/README.md](bench/README.md).

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This project is licensed under the Apache-2.0 License. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

### Third-party licenses

The replicator installs its runtime dependencies from PyPI, pinned with hashes in
`requirements.lock.txt`; none are copied into this repository. Two of them are not under a
permissive license:

- **mysql-connector-python**: GPL-2.0 with the Universal FOSS Exception 1.0. The exception
  allows it to be used with open-source software under an OSI-approved license such as
  Apache-2.0, so the replicator stays under Apache-2.0.
- **psycopg** (with psycopg-binary and psycopg-pool): LGPL-3.0. It is used unmodified as a
  separately installed library.

If you redistribute the replicator together with these libraries, review their licenses for
your case. See [NOTICE](NOTICE).
