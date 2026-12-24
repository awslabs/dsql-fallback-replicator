# dsql-fallback-replicator runbook

This runbook covers preparing, running, recovering and rolling back with
dsql-fallback-replicator, and taking it down at the end. New to the tool? Read
[getting-started.md](getting-started.md) first.

> [!IMPORTANT]
> This is an open-source project, not an AWS service, and it is not supported through AWS Support.
> It is provided as is under the Apache License 2.0. Before you use it in a production migration,
> review and test it in your own environment, including a rollback dry run
> (`dfr rollback --dry-run`), and work with your security and legal teams to meet your
> organization's security, regulatory and compliance requirements.

**How to use it.**

- In an incident, start with `dfr status`: its first line is the verdict
  ([reading status](#reading-status)).
- For a task, find its section in [Contents](#contents). On the host, `dfr help TOPIC` prints it.
- Every screen says what to do next ([how to read a screen](#how-to-read-a-screen)). This runbook
  adds what a screen cannot say: the choice, what is at risk, and what to do when its `next:` is
  not enough.
- Not sure what comes next? `dfr` alone prints the one command to run now, and changes nothing
  ([read-only and write commands](#read-only-and-write-commands)). The examples use the wrapper
  `dfr`, which runs every command, except help, with the service's files
  ([access and sudo](#access-and-sudo)).

## Contents

- [Reading status](#reading-status)
- [Status reasons](#status-reasons)
- Preparation:
  - [(a) infrastructure](#a-infrastructure)
  - [(b) start order around the cut over](#b-start-order-around-the-cut-over)
  - [(c) adding and excluding tables](#c-adding-and-excluding-tables)
  - [configuration files (config.d)](#configuration-files-configd)
  - [using it as a continuous replica](#using-it-as-a-continuous-replica)
  - [using an existing database](#using-an-existing-database)
  - [more than one replicator](#more-than-one-replicator)
- Recovery:
  - [why replication does not start](#why-replication-does-not-start)
  - [(d) replication is not running (process_down)](#d-replication-is-not-running-process_down)
  - [replacing the host](#replacing-the-host)
  - [(e) long target outage](#e-long-target-outage)
  - [(f) CDC stream FAILED](#f-cdc-stream-failed)
  - [(g) Kinesis retention exceeded](#g-kinesis-retention-exceeded)
  - [reloading tables (admin resync)](#reloading-tables-admin-resync)
  - [(h) dead letters](#h-dead-letters)
  - [incomplete transactions](#incomplete-transactions)
  - [(i) restart stop after repeated crashes (sentinel)](#i-restart-stop-after-repeated-crashes-sentinel)
  - [other status reasons](#other-status-reasons)
  - [(j) upgrading the replicator](#j-upgrading-the-replicator)
- Rollback:
  - [(k) rolling back to Aurora](#k-rolling-back-to-aurora)
  - [returning to DSQL after a rollback](#returning-to-dsql-after-a-rollback)
  - [(l) rollback dry run](#l-rollback-dry-run)
- Decommissioning:
  - [(m) taking the fallback down](#m-taking-the-fallback-down)
- [Read-only and write commands](#read-only-and-write-commands)
- [Access and sudo](#access-and-sudo)
- [Activity log](#activity-log)
- [Crash files](#crash-files)
- [Debug lines](#debug-lines)
- [Commands in progress](#commands-in-progress)
- [SQL shells](#sql-shells)
- [Exit codes](#exit-codes)
  - [How to read a screen](#how-to-read-a-screen)
- [JSON documents](#json-documents)
- [Downtime tolerance and Kinesis retention](#downtime-tolerance-and-kinesis-retention)
- [Security: IAM, database accounts and TLS](#security-iam-database-accounts-and-tls)
- [Known limitations](#known-limitations)
  - [Before you adopt it](#before-you-adopt-it)
  - [Values that do not arrive exactly](#values-that-do-not-arrive-exactly)
  - [What it costs to run](#what-it-costs-to-run)

## Reading status

`dfr status` answers "is it safe to roll back now?" with one verdict:

| Verdict | Exit code | Meaning |
|---|---|---|
| READY | 0 | replication is current, and every table has matched DSQL since its last reload ([verification](#verification)) |
| DEGRADED | 1 | replication runs, but a rollback has to wait: something needs attention, or tables are not verified yet |
| BROKEN | 2 | replication cannot be trusted right now; act now: what its `next:` says |
| UNAVAILABLE | 3 | no status: a configuration error, the target out of reach ([e](#e-long-target-outage)), a planned `not yet: …` ([why replication does not start](#why-replication-does-not-start)), or `the fallback is taken down` ([m](#m-taking-the-fallback-down)) |
| FROZEN | 4 | `rollback --apply` has run: the target belongs to the application ([k](#k-rolling-back-to-aurora)) |

Line 1 is the verdict and the first reason, each other reason a `✗` row under it, and `next:` the
one command to run now. `dfr status --verbose` adds a `Reasons` row with their codes: `dfr help`
with a code (`dfr help hold`) prints its row in [status reasons](#status-reasons), which names the
section to read. A note (`table_warnings (a note)`) does not lower the verdict, needs no fix before
a rollback, and shows only there.

```
$ dfr status
DEGRADED  3 records wait on a UNIQUE conflict
  ✗ 1 dead-letter record is pending

next: [host] see the holds:
    dfr status --verbose
```

Right after a start, the reason is `starting` (`DEGRADED  replication is starting`) until the
replicator judges replication, within a minute. Then it is `not_verified` until the first round has
compared every table ([verification](#verification)).

`dfr status --help` lists `--wait`, `--watch` and `--json`. `--wait` waits until every table has a
verification result: READY (exit 0) when a rollback could go ahead, DEGRADED (1) when a table
differs, or FROZEN; at most 24 hours (`--timeout`). It ends at once when waiting cannot help:
replication never started or is stopped, or the fallback is taken down. `--verbose` adds these
rows:

| Row | Meaning |
|---|---|
| Lag | what a rollback now could lose (RPO); `not measured` while the canary cannot be written to DSQL ([canary writer](#canary-writer)) or replication is down |
| Not applied yet | held records, dead letters and partly arrived transactions: a rollback's checks fail on each that is not 0 |
| Last verified | how many tables have matched DSQL row by row since their last reload, how many differ, and the oldest match |
| Resync | a reload of tables that runs, or the last one ([reloading tables (admin resync)](#reloading-tables-admin-resync)) |
| Safety margin | how long the replicator can stay stopped before unapplied changes expire from Kinesis ([retention](#downtime-tolerance-and-kinesis-retention)) |

**Time left.** `--verbose` says how long the first round of verification and a running resync have
left (`about 40m left`), and so does line 1 where it has room. While tables are compared, the live
line of `--wait` gives the estimate of the whole wait (`1m 5s of about 40m`). They appear only after
a minute and 10,000 rows of that work. `dfr verify`'s live line gives its estimate from the start
(`1m 5s of about 11m`). Each is an estimate: a table with wide rows takes longer than its count says.

## Status reasons

This table names the section that explains each reason code of `dfr status`, by verdict.

| Reason code | Verdict | Section |
|---|---|---|
| `cutback_unfinished` | FROZEN | [(k) rolling back to Aurora](#k-rolling-back-to-aurora), step 4 |
| `frozen` | FROZEN | [(k) rolling back to Aurora](#k-rolling-back-to-aurora), [returning to DSQL after a rollback](#returning-to-dsql-after-a-rollback) |
| `infeasible` | BROKEN | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `baseline_not_loaded` | BROKEN | [using it as a continuous replica](#using-it-as-a-continuous-replica), step 4 |
| `target_changed` | BROKEN | [why replication does not start](#why-replication-does-not-start) |
| `process_down` | BROKEN | [(d) replication is not running](#d-replication-is-not-running-process_down) |
| `headroom_critical` | BROKEN | [(e) long target outage](#e-long-target-outage) |
| `stream_failed` | BROKEN | [(f) CDC stream FAILED](#f-cdc-stream-failed) |
| `headroom_expired` | BROKEN | [(g) Kinesis retention exceeded](#g-kinesis-retention-exceeded) |
| `resync_unfinished` | BROKEN | [reloading tables (admin resync)](#reloading-tables-admin-resync) |
| `dlq_threshold` | BROKEN | [(h) dead letters](#h-dead-letters) |
| `incomplete_tx` | BROKEN | [incomplete transactions](#incomplete-transactions) |
| `sentinel` | BROKEN | [(i) restart stop after repeated crashes](#i-restart-stop-after-repeated-crashes-sentinel) |
| `canary_stalled` | BROKEN | [changes not flowing](#changes-not-flowing-canary_stalled) |
| `record_balance` | BROKEN | [record balance](#record-balance) |
| `resync_required` | BROKEN | [returning to DSQL after a rollback](#returning-to-dsql-after-a-rollback) |
| `starting` | DEGRADED | [reading status](#reading-status) |
| `unmapped_new` | DEGRADED | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `columns_not_replicated` | DEGRADED | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `target_unsure` | DEGRADED | [why replication does not start](#why-replication-does-not-start) |
| `headroom_low` | DEGRADED | [(e) long target outage](#e-long-target-outage) |
| `resync_running` | DEGRADED | [reloading tables (admin resync)](#reloading-tables-admin-resync) |
| `dlq_pending` | DEGRADED | [(h) dead letters](#h-dead-letters) |
| `canary_lag` | DEGRADED | [lag](#lag-canary_lag) |
| `shard_behind` | DEGRADED | [lag](#lag-canary_lag) |
| `canary_writer` | DEGRADED | [canary writer](#canary-writer) |
| `canary_unmeasured` | DEGRADED | [canary writer](#canary-writer) |
| `hold` | DEGRADED | [holds](#holds) |
| `stream_impaired` | DEGRADED | [CDC stream IMPAIRED](#cdc-stream-impaired) |
| `verify_mismatch` | DEGRADED | [verification](#verification) |
| `verify_failing` | DEGRADED | [verification](#verification) |
| `verify_incomplete` | DEGRADED | [verification](#verification) |
| `verify_stale` | DEGRADED | [verification](#verification) |
| `not_verified` | DEGRADED | [verification](#verification) |
| `verify_down` | DEGRADED | [verification](#verification) |
| `lww_anomaly` | DEGRADED | [LWW skip ratio](#lww-skip-ratio) |
| `inactive_slots` | DEGRADED | [inactive replication slots](#inactive-replication-slots) |
| `status_stale` | DEGRADED | [stale status](#stale-status) |
| `table_warnings` | note (READY) | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `config_not_applied` | note (READY) | [configuration files (config.d)](#configuration-files-configd) |
| `dry_run_overdue` | note (READY) | [(l) rollback dry run](#l-rollback-dry-run) |

---

## Preparation

### (a) Infrastructure

The host is an EC2 instance with an instance role, and a Session Manager managed node: the SSM
agent runs, and its role has `AmazonSSMManagedInstanceCore` or the same permissions. The admin
shell gets every script from it through Session Manager. The admin shell's IAM actions are in
[getting started, The admin shell's IAM actions](getting-started.md#the-admin-shells-iam-actions),
and `dfr setup admin-policy` on the host prints them as one policy
([the admin shell's policy](#the-admin-shells-policy)).

**Long commands and idle sessions.** CloudShell and Session Manager end a session after about 20
minutes without activity. During a long script, move the pointer in the window now and then, never
type: a key may answer the script's question. Run a long command on the host in tmux: a resync, or
a long `dfr start` or `dfr verify`. Type `sudo dnf install -y tmux`, then `tmux`; after a cut
session, `tmux attach`.

1. [host] Install the replicator on the EC2 instance. Size it with one vCPU more than the workers
   need: the continuous verification runs in a second process ([verification](#verification)).
   To pin a release, see [j](#j-upgrading-the-replicator).

   ```bash
   sudo dnf install -y git
   git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
   ```

   ```bash
   sudo sh ~/dfr/deploy/install.sh
   ```

   **You see:** `done: installed 0.1.0, commit …`, then `next:`. It writes no configuration and
   starts nothing. Each step, the build there before and the warnings are in its log,
   `sudo cat /var/log/dsql-fallback-replicator/install.log` (the run before: `install.log.1`).

   **SQL clients.** It installs psql for [SQL shells](#sql-shells). Add `--with-mysql-client` for a
   MySQL target, or `--no-sql-clients` for none. A host that does not reach the Amazon Linux
   repositories takes `--no-sql-clients` too: dnf would wait for them first. A client dnf could not
   install is no failed install: the SQL shell names it, with the command that installs it.

   **A host without internet access.** A host that reaches neither the repository nor PyPI
   installs from a bundle built where they are reachable, with [uv](https://docs.astral.sh/uv/):

   ```bash
   uv build
   shasum -a 256 dist/dsql_fallback_replicator-*.whl requirements.lock.txt > SHA256SUMS
   tar czf dfr-bundle.tgz dist/dsql_fallback_replicator-*.whl requirements.lock.txt SHA256SUMS \
     docs/runbook.md docs/getting-started.md docs/getting-started.ko.md deploy/ \
     examples/config.yaml
   ```

   Copy it to the host, unpack it, and run `sudo PIP_INDEX_URL=<mirror> sh deploy/install.sh`
   there: it checks `SHA256SUMS` and installs the wheel, and pip gets the dependencies from the
   mirror.

2. [host] Write the configuration:

   ```bash
   dfr configure
   ```

   Without Secrets Manager for the target's password, see [the three options](#database-accounts).
   On Aurora PostgreSQL, also set `target.database` (default `postgres`) when the tables are in
   another database: a wrong one still connects, and init's `connected to` line names it. Values
   that do not exist yet are fine: step 3 creates the streams, and the clone's script writes
   `target.host` again on the cut over day ([b](#b-start-order-around-the-cut-over), step 4).

   A file written by hand from `examples/config.yaml` is checked with the installed drop-ins over
   it, then installed:

   ```bash
   dfr config --file ~/config.yaml
   sudo install -b -m 0640 -o root -g dfr ~/config.yaml /etc/dsql-fallback-replicator/config.yaml
   ```

   Once a configuration is installed, change a value with `dfr config set KEY=VALUE`, never an
   editor ([configuration files](#configuration-files-configd)).

3. [admin shell] Create the AWS resources, in AWS CloudShell or on a workstation with admin
   credentials: the host has no permission to create them. The first time, paste the block
   `dfr configure` printed (getting started, Create the AWS resources); `dfr setup` on the host
   prints it again. The script prepares the AWS side only; the clone comes on the cut over day.
   What the block or `./dfr-run` can print in place of a script, and what to do:
   [getting started, When the admin shell runs no script](getting-started.md#when-the-admin-shell-runs-no-script).
   A new admin shell gets the tools from `dfr setup tools` on the host
   ([getting started, A new admin shell](getting-started.md#a-new-admin-shell)).

   **dfr-run and dfr-fetch.** Each later script comes from the host and runs in `~/dfr-setup`:

   | Command | What it does |
   |---|---|
   | `./dfr-run <form>` | gets `dfr-<form>.sh` from the host, shows what it creates, asks, then runs it; the values and every step are in `<form>.log` |
   | `<form>` | `prepare`, `clone`, `access`, `stream` or `teardown` |
   | `./dfr-run <form> --local` | runs the copy already fetched |
   | `./dfr-run <form> --yes` | asks nothing, for a script; without a terminal and without `--yes` it shows what it would create, says `dry run: nothing changed (no terminal to ask in)` and gives the command with `--yes` |
   | `./dfr-fetch <form>` | gets the script without running it, to read it first |
   | `NAME=value ./dfr-run <form>` | a value of the script, such as `CUTOVER_AT=…`, which the preview's rows then show; `I=…` or `R=…` name another host or Region |

   `./dfr-run` exits with the script's status, else 1 when no whole script came; 2 for the dry run
   or a name of no form; 130 after Ctrl-C. A host outside Session Manager prints the script itself
   (`dfr setup > dfr-prepare.sh`), which you copy to the admin shell.

   The admin shell runs, with its admin permissions, scripts that the replicator host generates:
   whoever controls root on the host controls what those scripts do. To read a script before it
   runs, get it without running it, read it, then run that copy:
   `cd ~/dfr-setup && ./dfr-fetch clone`, read `~/dfr-setup/dfr-clone.sh`, then
   `cd ~/dfr-setup && ./dfr-run clone --local` (the same for `prepare`, `access`, `stream` and
   `teardown`). The bootstrap block's last `if` runs `dfr-prepare.sh` at once (to write
   `dfr-fetch` and `dfr-run`): to read that one first, paste the block only up to its first `fi`,
   read `~/dfr-setup/dfr-prepare.sh`, then paste the rest of the block (from `if grep`).

   **You see:** while it runs, one line with the step and how many of the preview's rows are done
   (`◌ creating the CDC stream (2 of 5 done), 41s · safe to Ctrl-C`); then
   `done: 5 AWS resources are created`, counting those rows (`up to date` when it created none),
   then `next:` with the clone's script. Its steps are in `~/dfr-setup/prepare.log`; `VERBOSE=yes`
   on the run line also shows them on the screen, with each `aws` call. It is safe to run again:
   after a failure, fix the cause and run the same line again.

   **What the preparation creates:**
   - a Kinesis data stream: on-demand, records up to 10 MiB, at least 168 hours of retention
     ([retention](#downtime-tolerance-and-kinesis-retention)), encrypted with `alias/aws/kinesis`;
   - the CDC role `dfr-dsql-cdc-<h8>`, which Aurora DSQL assumes to write to that stream;
   - the CDC stream, `UNORDERED` and `JSON`, unless one already delivers to the Kinesis stream; one
     that is IMPAIRED stops the script ([CDC stream IMPAIRED](#cdc-stream-impaired));
   - the host's base policy `dsql-fallback-replicator-<h8>` ([IAM](#iam-least-privilege));
   - for a MySQL target, the clone's parameter group `dfr-<h8>`: the original's settings without
     the binlog's and GTIDs', with `binlog_format` OFF (ROW on RDS for MySQL),
     `log_bin_trust_function_creators=1` and a `max_allowed_packet` of 64 MiB. On RDS for MySQL,
     give `PARAMETER_GROUP_FAMILY` (`mysql8.0` or `mysql8.4`) when the script asks for it.

   `<h8>` is the first 8 hex digits of the SHA-256 of `source.kinesis_stream_arn`, so the
   replicators of one DSQL cluster (up to five) never share a role or a policy.

   **The CloudFormation form.** `dfr setup cloudformation > dfr-setup.yaml` writes the Kinesis
   stream, the CDC role and the host's base policy as a template. Deploy it with its header's
   command, as the stack `dfr-setup-<h8>`. Then create the CDC stream once, with the command of
   the stack's `CreateCdcStream` output: a second run makes a second stream.

   **SQL for a DBA.** `dfr setup sql` prints the DSQL role the replicator connects as, the canary
   schema and the two target accounts ([database accounts](#database-accounts)); with
   `source.database_role: admin` there is nothing to run. `dfr setup ddl` prints the `_dfr_meta`
   DDL, for a DBA who applies it instead of init.

4. The systemd unit (installed by step 1: nothing to do now). `install.sh` replaces the unit file at
   every upgrade, so change a setting with a drop-in, which survives it:
   `sudo systemctl edit dsql-fallback-replicator` (it applies from the next start: `dfr stop`, then
   `dfr start`). Keep `Restart=` and `RestartPreventExitStatus=` as they are: the
   [exit codes](#exit-codes) and the [restart stop](#i-restart-stop-after-repeated-crashes-sentinel)
   rely on them. Do not enable it yet: `dfr start` does, on the cut over day
   ([b](#b-start-order-around-the-cut-over), step 6).

5. Notices: optional. For the replicator's SNS notices, set a topic [host], then run the
   preparation again [admin shell] (`cd ~/dfr-setup && ./dfr-run prepare`): the host's policy
   lets it publish only to the topic the preparation saw.

   ```bash
   dfr config set "observability.sns_topic_arn=<sns-topic-arn>"
   ```

   Run the preparation again after a change of `source.kinesis_stream_arn`, `source.cluster_id` or
   `observability.cloudwatch_namespace` too: the policy names them. Several fallbacks can share a
   topic: each notice names its host, DSQL cluster and target.

   **CloudWatch metrics.** The replicator publishes them every minute, with nothing to set up, under
   `observability.cloudwatch_namespace` (default `DsqlFallbackReplicator`): `Alive`,
   `VerdictLevel`, `CanaryLagSeconds`, `EndToEndLagSeconds`, `MillisBehindLatest`,
   `RetentionHeadroomHours`, `CanaryStalled`, `DlqPending`, `HoldCount`, `HoldOldestAgeSeconds`,
   `IncompleteTransactions`, `UnmappedNewTables`, `ColumnsNotReplicated`, `InfeasibleTables`,
   `StreamImpaired`, `VerifyMismatchTables`, `VerifyProcessUp`, `CommitSecondsMax` and the record
   counts.

### (b) Start order around the cut over

The replicator writes to a **copy-on-write clone** of the original cluster. The original stays as
it was at the cut over, a second way back: keep it until the fallback is decommissioned. The CDC
stream only captures changes committed after it became ACTIVE. With `target.existing` the
replicator writes to that database instead, and step 4 is left out
([using an existing database](#using-an-existing-database)). Steps 2 and 3 still apply: the two
directions would undo each other's changes, and nothing would tell you.

1. [admin shell] Before the cut over, create the CDC stream and wait for `ACTIVE`: the
   preparation script does both ([a](#a-infrastructure), step 3). It may be created early, while
   the forward CDC still runs: the changes it applies to DSQL then flow through the stream too,
   which allows a [rehearsal](#rehearsal-before-the-cut-over).
2. Stop the application's writes to the original cluster.
3. Wait until the forward CDC has applied everything to DSQL, then stop it.
4. [admin shell] Create the clone (getting started, Create the clone):

   ```bash
   cd ~/dfr-setup && ./dfr-run clone
   ```

   **`cutover_at` must be before the application's first write to DSQL; earlier is safe.** The
   script's first run pins the time it started, before it creates anything, in
   `~/dfr-setup/dfr-clone.<clone>.cutover_at`. Every later run in that admin shell keeps it. Once
   its `! cutover_at` row shows, the application may move on (step 5): any clone taken after step 3 holds
   the same data. The replicator reads from 5 minutes before `cutover_at`. To pin another time, give
   it on the run line:

   ```bash
   cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone
   ```

   In another admin shell, with no pin file but the clone already there, it pins 15 minutes before
   the clone's creation (on RDS, the restore time if that is earlier).

   It creates or changes:
   - the clone of `target.clone_of` and its writer `<clone>-1`, with the original writer's
     instance class, tagged as the original's fallback, with deletion protection on (on MySQL with
     the parameter group of [a](#a-infrastructure), step 3);
   - on RDS (`target.platform: rds`), no clone: a point-in-time restore of the original instance
     to `RESTORE_TIME`, a UTC time after the forward CDC's last apply;
   - with the original's admin user secret configured, an admin password for the clone that RDS
     manages, whose secret replaces the original's; a dedicated account's secret stays
     ([database accounts](#database-accounts));
   - for a secret or IAM, the host's target policy `dsql-fallback-replicator-target-<h8>`
     ([IAM](#iam-least-privilege));
   - only when the host cannot reach the clone's port, a security group `dfr-fallback-db-<clone>`
     that lets in the host's own security groups; when every group is shared, give one with
     `HOST_GROUPS=<security-group-id>` on the run line;
   - on the host, `config.d/50-clone.yaml`: `target.host`, the clone's secret if it made one,
     `baseline.start: at-timestamp` and `baseline.cutover_at`
     ([configuration files](#configuration-files-configd)).

   **You see:** `done: clone <clone> is ready`, then `next: [host] start replication before
   <deadline> UTC:` with `dfr start`. Its steps are in `~/dfr-setup/clone.log`.

   AWS applies the host's target policy over minutes: until then the same read of the secret is
   allowed and denied by turns. So the script's last step reads the secret from the host, through
   Session Manager and without showing it, until 25 reads in a row pass: about 30 seconds when the
   policy is applied already, 10 minutes at most. After that it says `done` with a `!` row; a
   refused `dfr start` then needs only a few minutes more. A denial for another reason (an
   explicit deny, the KMS key) is a `!` row at once, with who must allow it before replication
   starts; a secret that is not there or not reachable is one too, and `dfr start` says what to do.
   With IAM database authentication the delay is
   the same and the script does not wait: if the login is refused, wait a few minutes.
5. Cut the application over to DSQL. If it can wait for the clone and for step 6, start first:
   with nothing written yet, the row counts match exactly.
6. [host] Start replication on the clone:

   ```bash
   dfr start
   ```

   Behind one question, it prepares the target (init), checks as the replicator would, samples 30
   seconds of the conversion, then enables and starts the service. Its preview lists what init
   changes (`would prepare the clone <clone> for replication (one way):`), and it asks
   `Type yes to prepare it and replicate N tables`; the clone's question confirmed that the
   migration's replication has stopped. On a preparation day, answer no: nothing is written. It
   ends `done: replication is on`. `dfr check` shows the same checks without writing, and
   `dfr init` prepares the target alone. Until replication starts, `dfr status`, `dfr check`,
   `dfr init` and a `dfr start` on a prepared target say by when replication must start
   (`next: [host] start replication before <deadline> UTC:`): 5 minutes before `cutover_at`, plus
   the Kinesis retention, less a minute. Past it, records may have expired, and init gives the way to rebuild
   the target from DSQL.

   **Row counts.** The first init compares the row counts of DSQL and the target. Counts prove no
   row: the first round of verification does ([verification](#verification)).

   | At the first start | Do |
   |---|---|
   | a few rows more in DSQL, from the writes since `cutover_at` | `dfr start --accept-row-count-mismatch`. A rollback refuses a table until verification matched it. Do not reload them before the start: nothing replicates meanwhile |
   | the target has more rows, or far fewer | the clone is probably not from the cut over: make it again, or accept and reload those tables with `dfr admin resync --tables <table>` once replication is on |
   | you cannot trust the target at all | `dfr config set baseline.mode=snapshot`, then start; its `next:` gives `dfr admin resync --all`, which loads every table ([reloading tables](#reloading-tables-admin-resync)) |

7. [host] Wait until every table is compared:

   ```bash
   dfr status --wait
   ```

   **You see:** at the end, `READY  replication is current; every table matches DSQL (34m 10s)`
   (how long it waited, from a minute on), or DEGRADED with the tables that differ and `next:` with
   what to do. Until then `dfr status` says
   `DEGRADED  not ready to roll back yet: comparing tables (1 of 7 done)`, and a rollback refuses
   the tables not verified yet. The first round compares every table row by row: hours on a large
   database ([verification](#verification)).
8. Within the first weeks, run the rollback dry run ([l](#l-rollback-dry-run)).

#### Rehearsal before the cut over

A rehearsal runs the whole path on real data before the cut over, while the forward CDC still runs:
its writes into DSQL flow through the CDC stream as the application's will. Stop the rehearsal
(step 7) before production's `dfr start`: two replicators reading one Kinesis stream share its read
limits per shard (five `GetRecords` calls per second).

1. [admin shell] Create the CDC stream and the Kinesis stream
   ([b](#b-start-order-around-the-cut-over), step 1) and wait for `ACTIVE`.
2. [host] After `dfr configure`, write the rehearsal's configuration, `rehearsal.yaml`, next to
   the service's:

   ```bash
   dfr configure --rehearsal rehearsal
   ```

   It takes `config.yaml`'s own values, never `config.d/`'s, with three changes:
   - its target is its own clone, `<clone_of>-rehearsal`, so its `_dfr_meta` goes away with it;
   - it has no SNS topic, and its metrics go to the service's namespace with `/rehearsal` after it;
   - a `password_env` gets a variable of its own, with `_REHEARSAL` after the service's name:
     `dfr --config rehearsal config set-password DFR_TARGET_PASSWORD_REHEARSAL` writes it.

   A rehearsal file written elsewhere is installed as the service's is:
   `sudo install -b -m 0640 -o root -g dfr ~/rehearsal.yaml /etc/dsql-fallback-replicator/rehearsal.yaml`.

   Each of its commands starts with `dfr --config rehearsal` ([access and sudo](#access-and-sudo)),
   and that alone says what to do next. `dfr start`, `dfr stop` and the unit are the service's
   only: the rehearsal runs in the foreground (step 5).
3. Create the rehearsal clone **after** the stream is ACTIVE: a clone taken before would miss what
   was committed in between. [host] `dfr --config rehearsal setup` prints the admin shell's
   commands that get the rehearsal's preparation script. [admin shell] Run them, then:

   ```bash
   cd ~/dfr-setup && ./dfr-run clone-rehearsal
   ```

   It writes `rehearsal.d/50-clone.yaml`, never the service's `config.d/`. For a secret or IAM it
   writes the host's target policy for the rehearsal clone; the production clone's script writes
   it again on the cut over day.
4. [host] Prepare the target. The flag declares what is true here: the forward CDC does not read
   the rehearsal clone.

   ```bash
   dfr --config rehearsal init --confirm-migration-complete
   ```

   While the forward CDC lags, row counts can differ: wait, or accept with
   `--accept-row-count-mismatch`.
5. [host] Try the conversion, then run it in the foreground, in a terminal:

   ```bash
   dfr --config rehearsal run --dry-run --duration 2m
   dfr --config rehearsal run
   ```

   In another terminal, `dfr --config rehearsal status --watch` until READY.
6. [host] Run `dfr --config rehearsal verify` for every table, then
   `dfr --config rehearsal rollback --dry-run`. The mapping, the conversions, the throughput and
   the rollback plan are now checked on real data.
7. Take the rehearsal down in its own two parts, as [m](#m-taking-the-fallback-down) takes the
   service's. First stop its replication, which runs in the foreground (Ctrl-C in its terminal).

   **The host part** [host], as root with the program itself. `dfr --config rehearsal teardown`
   refuses: the wrapper runs a teardown as root for the service's file only.

   ```bash
   sudo DFR_STATE_DIR=/var/lib/dsql-fallback-replicator \
     DFR_ENV_FILE=/etc/dsql-fallback-replicator/env \
     /opt/dsql-fallback-replicator/bin/dsql-fallback-replicator \
     /etc/dsql-fallback-replicator/rehearsal.yaml teardown
   ```

   A host part that stopped short is finished with the same command, never with `dfr teardown`.

   **The AWS part** [admin shell]: `cd ~/dfr-setup && ./dfr-run teardown-rehearsal`. It deletes
   only the rehearsal clone, when `delete` was typed in the host part, with a final snapshot, and
   its security group. The streams, the CDC role, the host's policies and the parameter group
   stay: the service uses them.

   Last, delete `/etc/dsql-fallback-replicator/rehearsal.yaml` and `rehearsal.d/` next to it. The
   production clone starts with its own `_dfr_meta` and `cutover_at`, so it does not read the
   rehearsal period again.

### (c) Adding and excluding tables

A table or column created in DSQL after the cut over is not replicated until it is added to the
target or left out on purpose. Until then a rollback refuses, since it would lose that data.

| `status` shows | What it means | What to do |
|---|---|---|
| `unmapped_new` (DEGRADED) | DSQL has a table the target lacks | add it (below), or leave it out |
| `columns_not_replicated` (DEGRADED) | a replicated table has a DSQL column the target lacks | add it (below), or leave it out |
| `infeasible` (BROKEN) | a table cannot be replicated as it is, such as a key type the target cannot hold | `dfr status --tables schema.table` gives the reason: fix the target table, or leave it out |
| `table_warnings` (note) | a table replicates with a caveat, such as a shorter target column: values that do not fit become [dead letters](#h-dead-letters) | read them once with `dfr status --tables --verbose`; the note lasts 30 days after the first run |

**To add a table or a column** to the target:

1. [host] Create the table with the same columns and primary key, or add the column with the same
   name and a type the replicator converts: `dfr shell target --write`.
2. [host] Have the replicator take the new mapping: `dfr admin mapping refresh`.
3. [host] Copy the table's rows, which also fills a new column's earlier values:
   `dfr admin resync --tables schema.table` ([reloading tables](#reloading-tables-admin-resync)).
4. [host] Check it: `dfr verify --tables schema.table`.

**To leave a table out**, add it to `mapping.exclude_tables`, or keep only whole schemas with
`mapping.include_schemas`: `dfr config set mapping.exclude_tables+=app.audit`, then `dfr start` to
apply it. Entries are exact `schema.table` names: a pattern such as `app_demo.*`, or a misspelt
name, excludes nothing, and init warns. Check the `N excluded` count of init's mapping line.

**To leave a column out**, list it in `mapping.exclude_columns`, keyed by its table:
`dfr config set mapping.exclude_columns.app.orders+=note`, then `dfr start`. A GENERATED target
column needs nothing: the target computes it.

**To put one back**, take it out of the list (`dfr config set mapping.exclude_tables-=app.audit`),
then `dfr start`. Its changes while it was left out were not replicated: copy it with
`dfr admin resync --tables app.audit`. The same holds for a schema added to
`mapping.include_schemas`.

**Tables excluded at init.** `dfr start --exclude-unsupported-tables` leaves out the tables that
cannot be replicated and records them; a rollback loses their changes.
`dfr status --tables --verbose` lists them as `excluded at init`. After fixing one, `dfr start`
takes it off the record and restarts replication; then copy it with
`dfr admin resync --tables schema.table`.

**To pin the mapping**, `dfr admin mapping export` prints a `mapping:` section that names every
table. Put it in a drop-in of your own, such as `config.d/40-mapping.yaml`, or in place of the
`mapping:` section of `config.yaml`, never below it: a key given twice is refused. Then edit what
should differ.

### Configuration files (config.d)

The replicator reads `config.yaml` and the drop-ins next to it, in `config.d/`; a rehearsal's
`rehearsal.yaml` reads `rehearsal.d/`. They merge in this order, and a later layer wins:

| Layer | Written by | Note |
|---|---|---|
| `config.yaml` | you, or `dfr configure` | the tool never rewrites it |
| `config.d/` names below `50`, such as `40-mapping.yaml` | you | install them root:dfr 0640, like the main file |
| `config.d/50-access.yaml` | the access script, with `target.existing` | the host's access record (`target.access.*`); each run replaces it whole |
| `config.d/50-clone.yaml` | the clone's script | `target.host`, the clone's secret, `baseline.start` and `baseline.cutover_at`; each run replaces it whole |
| `config.d/90-local.yaml` | `config set`, and `dfr configure` on a host with a configuration | configure then writes only the answers that differ |
| `DFR__SECTION__KEY` | the environment file | sudo drops the caller's own `DFR__…` variables ([access and sudo](#access-and-sudo)) |
| `--set KEY=VALUE` | the command line | for one read-only command (not `logs`, `config` or `setup`), `dfr run` or `rollback --dry-run`; every other command refuses it |

Any other name from `50` up is refused, so the tool's values win over your drop-ins. Mappings
merge key by key; a list or a scalar of a later layer replaces the earlier one whole.

**Change a value with `dfr config set KEY=VALUE`**, not an editor. It shows the change and asks,
then prints its undo and what to run next:

```
$ dfr config set baseline.mode=snapshot mapping.exclude_tables+=app.audit
would change config.d/90-local.yaml:
  baseline.mode           declared (config.yaml:10) → snapshot
  mapping.exclude_tables  [] (default) → [app.audit]

Type yes to write it (Enter cancels): yes
changed in config.d/90-local.yaml (the previous one: 90-local.yaml.bak):
  baseline.mode           declared (config.yaml:10) → snapshot
  mapping.exclude_tables  [] (default) → [app.audit]
to undo:
    dfr config set mapping.exclude_tables-=app.audit baseline.mode=

next: [host] restart replication to apply it:
    dfr start
```

`dfr start` checks the new configuration first and refuses one that does not pass. Once stopped,
the next is `start replication to apply it`; before the first start, `dfr check`.

| Form | What it does |
|---|---|
| `KEY=VALUE` | sets a value |
| `KEY=null` | writes an explicit null for an optional key, such as no SNS topic over the one `config.yaml` sets |
| `KEY+=ITEM`, `KEY-=ITEM` | adds or removes an item of a list, or of a map of lists such as `mapping.exclude_columns.app.orders` |
| `KEY=` | takes the key out of `90-local.yaml`, so the value below it applies again |

`dfr config` checks the configuration as the replicator reads it and says what needs a look.
`dfr config KEY` shows a value with the file and line that set it; `dfr config --help` lists the
rest.

**`baseline.cutover_at`** takes dfr's own form, as its screens show a time (`2026-12-03 04:59 UTC`,
the seconds optional). It also takes ISO 8601 with `Z` or an offset, such as
`2026-12-03T04:59:00Z`. Quote dfr's form for the shell:
`dfr config set baseline.cutover_at='2026-12-03 04:59 UTC'`. Any other form is refused, wherever
it is given.

**When a change applies.** The replicator reads the configuration when it starts, so a change
applies at the next `dfr start`. Until then `status` notes `config_not_applied`, and `dfr check`
reports `config_not_checked`.

**A new `config.yaml` over an old `config.d`.** Where an earlier fallback left drop-ins the tool
wrote ([m](#m-taking-the-fallback-down)), `dfr configure` refuses before its first question and
prints the moves (exit 2):

```
$ dfr configure
refused: config.d still has values dfr wrote for an earlier config.yaml
  ✗ 50-clone.yaml, written by dfr setup clone
  ! no teardown recorded: if config.yaml was moved by mistake, put it back

next: [host] move it aside, then configure again:
  -- copy from here: 4 lines -----------------------------------------------
    D=/etc/dsql-fallback-replicator/set-aside-$(date -u +%Y%m%d-%H%M)
    sudo mkdir "$D"
    sudo mv /etc/dsql-fallback-replicator/config.d/50-clone.yaml "$D"/
    dfr configure
  -- to here ---------------------------------------------------------------
```

The `!` row shows only when no teardown is recorded for this `config.yaml`: then the file may have
been moved or deleted by mistake, and putting it back keeps its values, with `config.d`. What each
drop-in sets, and when it was written, is in the command's record,
`dfr logs --activity -n 1 --output`. Your own drop-ins, below `50`, stay and apply: the done
screen names them in a `!` row.

The codes of `dfr config`'s items:

| Code | Mark | What it means |
|---|---|---|
| `config_invalid` | ✗ | the configuration refuses a value: replication would not start, and `config set` cannot write to it |
| `config_warning` | ! | a value works but needs a look, such as a key given under both its old and its new name |
| `config_replaced` | ! | a later layer replaces a value of `config.yaml`, so an edit there does nothing; keep both only on purpose |
| `password_unused` | ! | `config set-password` wrote a variable the configuration does not read |

Keep copies of the configuration off the host ([replacing the host](#replacing-the-host)):
`config.yaml`, `config.d/` and the environment file, or at least `dfr config --changed --json`.

---

### Using it as a continuous replica

dfr can also replicate into a target that is not a clone, such as a reporting copy, as a standing
one-way replica. How the host reaches the target decides the setup:

- The database's own RDS endpoint (a cluster's writer endpoint or an instance's), in the same
  Region and account: set
  `target.existing` and follow [using an existing database](#using-an-existing-database). The
  teardown then never deletes it, and the access script grants the host's access.
- A CNAME, another host, or a database in another Region or account: leave `target.existing` out.
  Granting the host's access to the target and its secret is yours. Never give a proxy, a reader or
  a custom endpoint.

1. Create the target tables yourself, with the same schema and table names (or
   `mapping.table_overrides`) and the same primary keys. DDL is not replicated: apply a later
   schema change to both sides, as in [c](#c-adding-and-excluding-tables).
2. [host] Set `baseline.mode: snapshot` and leave `target.clone_of` out. With a Kinesis stream
   older than its retention, also set `baseline.cutover_at` to the current time. Then
   [admin shell] create the Kinesis stream and the CDC stream with the preparation script
   ([a](#a-infrastructure), step 3), not with `dfr setup clone`.
3. [host] Start replication: `dfr start --confirm-migration-complete`. The option confirms that
   nothing replicates from the target back into DSQL.
4. [host] Once the CDC stream is `ACTIVE`, load the current rows while the replicator applies the
   changes: `dfr admin resync --all` ([reloading tables](#reloading-tables-admin-resync)), then
   `dfr verify`. Until the tables are loaded, `status` is BROKEN with `baseline_not_loaded`.

**Before relying on it:**

- The target is the replicator's: nothing else may write the replicated tables, since a later
  change from DSQL overwrites such a write. Reading is fine.
- Readers see each row converge, not whole transactions. Foreign keys are not enforced while
  replicating. On MySQL, init drops the triggers of replicated tables
  ([known limitations](#known-limitations)).
- `dry_run_overdue` is a note after 30 days without a rollback dry run
  (`rollback.dry_run_reminder_days`). It does not lower the verdict.
- Never run `rollback --apply`: it freezes replication for good and hands the target to an
  application.

### Using an existing database

With `target.existing` the replicator writes into a database you keep: a reporting copy, the
database the application used before the migration, or another team's. No clone is made, and the
teardown never deletes the database. Without it, dfr makes a clone on the cut over day
(`target.clone_of`), and the teardown can delete the clone.

**How to set it.** `dfr configure` asks: answer 2 at `Where does the replicator write?`, or give
`dfr configure --target-host <writer endpoint>`. It then asks whether the database holds what DSQL
held at the cut over (the declared baseline, below). `target.host` must be the database's own RDS
endpoint (the table below); a proxy, a reader or a custom endpoint is refused. For a CNAME, an
address, or a database in another Region or account, leave `target.existing` out and follow
[using it as a continuous replica](#using-it-as-a-continuous-replica).

Choose the database before the access script runs. Once the host's access is recorded, or init has
run on the database, `target.existing`, `target.host` and `target.clone_of` stay fixed until the
fallback is taken down. `target.port` and the credentials stay settable.

**What dfr adds:**

- `_dfr_meta`, which init creates. One dfr deployment per database: another setup's `_dfr_meta` is
  refused (`other_setup_existing`).
- On MySQL, init saves the triggers of the replicated tables in `_dfr_meta` and drops them. The
  teardown and a rollback create each again as its own definer. One the teardown cannot create as
  its definer goes to `pending-triggers-<config>.sql` in the state directory, for the owner.
- On the AWS side, the host's target policy and at most one tagged ingress rule (below).

**What it never does.** Nothing in dfr deletes, stops, reboots, renames, tags or modifies the
database. It changes no parameter group and attaches no security group to it. It adds no
address-range or prefix-list rule, turns on no IAM authentication and rotates no secret. The binlog
and the other server settings it needs are the owner's to set: `dfr check` lists them, with no
command.

**The first init also checks** `existing_rows`, in snapshot mode, and `existing_fk_children`
([why replication does not start](#why-replication-does-not-start)). Each fails until
`--accept-target-rows` accepts it, as a warning.

**The declared baseline** skips the first load. Use it if the database held what DSQL held at the
cut over: the application wrote to it until then, and not after. Before the first start, set
`baseline.cutover_at` to the time it last held what DSQL held:
`dfr config set baseline.mode=declared baseline.start=at-timestamp baseline.cutover_at='<cut over time>'`.
The first init then compares the row counts (`baseline_mismatch`). Otherwise keep
`baseline.mode: snapshot`: its first load replaces the rows already there and deletes the rows DSQL
lacks.

**The access script** writes the host's target policy, `dsql-fallback-replicator-target-<h8>`, on
the host's role: the database's secrets and their customer managed KMS keys, or `rds-db:connect`.
As its last step it waits until AWS has applied it, as the clone's script does
([b](#b-start-order-around-the-cut-over), step 4). When the KMS key still refuses after that, the
key's own policy may not let IAM policies allow `kms:Decrypt`: its owner changes it.
The script refuses the master user's secret unless `MASTER_SECRET=yes`; a dedicated account is
better ([database accounts](#database-accounts)).

| | Aurora | RDS instance | RDS Multi-AZ DB cluster |
|---|---|---|---|
| `target.host` | the cluster's writer endpoint | the instance's endpoint | the cluster endpoint |
| engines | `aurora-mysql`, `aurora-postgresql` | `mysql`, `postgres` | `mysql`, `postgres` |
| `rds-db:connect` on | `DbClusterResourceId` (`cluster-…`) | `DbiResourceId` (`db-…`) | `DbClusterResourceId` |

**The ingress rule.** With `INGRESS_GROUP=<security-group-id>`, one of the database's groups, the
script adds one tagged rule there: tcp on the database's port, from the host's security group,
never an address range. A group that also serves other resources needs `SHARED_GROUP=yes` too: the
rule lets the host reach them all. The teardown revokes only that rule, and never one dfr did not
tag.

**Another VPC.** The script adds no rule across VPCs. The database's owner routes between the two
VPCs, by peering or a transit gateway, and allows the host on the database's port by hand. Then
run the access script again without `INGRESS_GROUP`: it finds the host reaching the database.

**Customer managed KMS keys.** A key policy that does not let IAM policies grant `kms:Decrypt`,
unlike the default key policy, needs the host's role added by the key's owner
([IAM](#iam-least-privilege)).

**With the CloudFormation form** of the preparation, the template grants no access to the target:
run `cd ~/dfr-setup && ./dfr-run access` after the stack is deployed.

The access script's IAM actions are in [the admin shell's policy](#the-admin-shells-policy). What
the teardown takes off: [m](#m-taking-the-fallback-down).

### More than one replicator

One host runs one replicator: the systemd unit `dsql-fallback-replicator` with one
`/etc/dsql-fallback-replicator/config.yaml`. Another terminal on that host is the same replicator,
and `dfr --config NAME` is for a [rehearsal](#rehearsal-before-the-cut-over), which runs in the
foreground, not a second service. For more DSQL clusters or more targets, set up one replicator
per host:

- Each gets its own EC2 instance and its own `dfr configure`, from [a](#a-infrastructure) on.
- Each gets its own Kinesis stream: answer configure's `Kinesis stream for the CDC records` with
  another name than `dfr-cdc`. The names the preparation makes (`dfr-dsql-cdc-<h8>`,
  `dsql-fallback-replicator-<h8>`, `dfr-<h8>`) come from the stream's ARN, so each replicator gets
  its own.
- At most 5 replicators per DSQL cluster, one CDC stream each, all with the same
  `source.canary_schema` ([known limitations](#known-limitations)).
- One replicator per target: the lease in `_dfr_meta` keeps a second one from writing.
- The admin shell's `~/dfr-setup` serves one host at a time: its tools get the scripts from the
  host whose block wrote them last, and it has one teardown state file (`dfr-teardown.state`). Do
  one replicator's admin shell steps at a time, and finish a teardown before the next. Before a
  step for another host, paste the block that the step's form prints on that host (`dfr setup
  clone`, for example), or put `I=<its instance id>` before `./dfr-run`.

## Recovery

### Why replication does not start

`dfr check` says whether replication would start, with init's checks, as the service user. It
changes nothing. Line 1 says whether it would start, each check that blocks is a `✗` row, and
`next:` the command that clears the first. `dfr start`, `dfr init` and `dfr run --dry-run` end with
the same `✗` rows. A target not prepared yet blocks nothing: the start prepares it (exit 1 all the
same):

```
$ dfr check
not yet: replication has not started

next: [host] start replication before 2026-12-25 02:47 UTC:
    dfr start
```

`dfr check --verbose`, and the command's record (`dfr logs --activity -n 1 --output`), list every
check with its code, and what the first start's init would change.

| Code | Mark | Meaning | What to do |
|---|---|---|---|
| `aws_missing` | ✗ | before the clone: the AWS preparation is not done | the preparation ([a](#a-infrastructure), step 3) |
| `cdc_not_active` | ✗ | before the clone: the CDC streams into the Kinesis stream are FAILED or deleted | a new CDC stream ([f](#f-cdc-stream-failed), step 2) |
| `no_clone` | ✗ | `target.clone_of` is set, and the clone is not made yet | on the cut over day, once the migration's replication has stopped: the clone's script; after a teardown, `dfr` |
| `taken_down` | ✗ | a teardown is recorded on this host: the fallback is taken down, or a part of the teardown is left | nothing once both parts are done; else its `next:`, as `dfr` gives it ([m](#m-taking-the-fallback-down)) |
| `no_access` | ✗ | `target.existing` is set, and the host's access is not done yet | the access script ([using an existing database](#using-an-existing-database)) |
| `not_prepared` | ✗ | init has not prepared this target | `dfr start` prepares it after it asks; `dfr init` prepares it alone |
| `migration_not_confirmed` | ✗ | the migration was not confirmed finished | finish it ([b](#b-start-order-around-the-cut-over), steps 2 and 3) |
| `baseline_mismatch` | ✗ | the first init's row counts differ | a few rows more in DSQL: the command it prints; else make the clone again, or accept and reload those tables ([b](#b-start-order-around-the-cut-over), step 6) |
| `existing_rows` | ✗ | snapshot mode on `target.existing`: the first load overwrites or deletes the rows already there | `--accept-target-rows` if it is meant, else the declared baseline ([using an existing database](#using-an-existing-database)) |
| `existing_fk_children` | ✗ | with `target.existing`: rows outside the replication reference rows the load may delete | `--accept-target-rows` if it is meant |
| `target_unrecorded` | · | the target's cluster is recorded only once the first init passes | nothing |
| `target_unreachable` | ✗ | the target does not answer; the item says why | before the first start, this host's path to the target's port; after it, the replicator retries ([e](#e-long-target-outage)) |
| `target_credentials` | ✗ | no IAM token or password variable for the replicator's account | for a password variable, `dfr config set-password <NAME>` |
| `target_login` | ✗ | the target refused the replicator's account: credentials, TLS or database | with `password_env`, `dfr config set-password <NAME>` |
| `target_secret` | ✗ | the host cannot read the target's secret; the item says why | soon after the clone's or access script, wait a few minutes; later, that script again; a refused KMS key may need its owner or your AWS administrator |
| `sentinel` | ✗ | restarts are stopped after repeated crashes | [i](#i-restart-stop-after-repeated-crashes-sentinel) |
| `state_store` | ✗ | `_dfr_meta` is missing, or at another schema version | missing or older: `dfr start` prepares or migrates it, one way; newer: install the build that wrote it ([j](#j-upgrading-the-replicator), step 2) |
| `frozen` | ✗ | a rollback froze replication | nothing to start ([returning to DSQL](#returning-to-dsql-after-a-rollback)) |
| `return_to_dsql` | ✗ | unfrozen, and the tables were not loaded from DSQL again | [returning to DSQL](#returning-to-dsql-after-a-rollback) |
| `resync_required` | ! | unfrozen and not loaded from DSQL again, in snapshot mode with an init since the unfreeze | `dfr admin resync --all` once replication is on |
| `state_dropped` | ✗ | this target's replication state was dropped | [returning to DSQL](#returning-to-dsql-after-a-rollback) |
| `drop_marker` | ✗ | the record of a state drop cannot be read | what the item says |
| `init_not_passed` | ✗ | no init has passed since `_dfr_meta` was made or reset | `dfr start`: init runs first |
| `kinesis_unreachable` | ✗ | cannot tell: Kinesis is out of reach or limits the calls | try again in a minute |
| `kinesis_denied` | ✗ | AccessDenied on the Kinesis stream | the preparation again; an explicit deny or a permissions boundary is your AWS administrator's |
| `kinesis_missing` | ✗ | the Kinesis stream does not exist | check `source.kinesis_stream_arn` |
| `kinesis_error` | ✗ | another error from Kinesis | what the item says |
| `stream_identity` | ✗ | init has not recorded the stream identity | `dfr start`: init records it |
| `stream_replaced` | ✗ | the CDC or Kinesis stream is another than init recorded | [f](#f-cdc-stream-failed), steps 3 and 4 |
| `cdc_stream_failed` | ✗ | the CDC stream is FAILED | [f](#f-cdc-stream-failed) |
| `other_setup` | ✗ | the recorded identity is of another DSQL cluster or engine | check the configuration first: a state reset discards all replication state |
| `other_setup_existing` | ✗ | with `target.existing`: `_dfr_meta` is another dfr deployment's | a database of its own; never `admin state reset` ([using an existing database](#using-an-existing-database)) |
| `config_not_checked` | ✗ | the configuration differs from the one init checked; a `!` once started | `dfr start`: init checks it first |
| `config_unrecorded` | · | an older init recorded no configuration | `dfr init` |
| `target_changed` | ✗ | `target.host` reaches another cluster than the first init recorded | `dfr config target.host` says which file sets it |
| `target_unsure` | ! | the server cannot tell whether it is the recorded cluster | check `dfr config target.host`; `rollback --apply` refuses it until `--force` |
| `target_not_clone` | ✗ | `target.host` from `50-clone.yaml` does not reach the clone `dfr setup clone` made | `dfr config target.host` |
| `target_manual` | ! | `target.host` was not written by `dfr setup clone` | check that it is the clone made at the cut over |
| `target_existing` | ✓ | `target.existing` names the database: no clone to check | nothing; the teardown leaves the database and its data |
| `catalog_empty` | ✗ | the cached DSQL catalog is empty | `dfr start`: init caches it again |
| `catalog_other_cluster` | ✗ | the cached DSQL catalog is another cluster's | check `source.cluster_id` first: a state reset discards all replication state |
| `infeasible` | ✗ | tables cannot be replicated, and `mapping.on_infeasible` is `fail` | fix them, or `dfr start --exclude-unsupported-tables` ([c](#c-adding-and-excluding-tables)) |
| `mapping` | ✗ | another problem with the mapping | what the item says ([c](#c-adding-and-excluding-tables)) |
| `new_tables` | ! | DSQL has tables the target lacks: a rollback loses their rows | create and copy them, or leave them out ([c](#c-adding-and-excluding-tables)) |
| `triggers` | ✗ | a MySQL trigger on a replicated table would fire | `dfr start`: init saves and drops it |
| `existing_triggers` | ! | with `target.existing`, MySQL: saved triggers whose definer is another account | nothing now; if their definer cannot create them again, they are printed for the owner |
| `trigger_lock_wait` | ✗ | with `target.existing`, MySQL: a `DROP TRIGGER` waited 10 seconds for a transaction | the command it prints, once the table is quiet |
| `dlq_threshold` | ✗ | pending dead letters at or over `policy.dlq_threshold`; a resync's do not count | [h](#h-dead-letters) |
| `out_of_retention` | ✗ | records after a checkpoint may have expired from Kinesis | [g](#g-kinesis-retention-exceeded) |
| `never_read_expired` | ✗ | no shard was read yet, and records may have expired | if the target holds every change up to a known time, set `baseline.cutover_at` to it; else [g](#g-kinesis-retention-exceeded) |
| `declared_trim_horizon` | ✗ | a clone's baseline would be read from the trim horizon | the clone's script again; for a clone made by hand, set `baseline.start` and `baseline.cutover_at` |
| `cutover_ahead` | ! | `baseline.cutover_at` is over 5m ahead of this host's clock, so the replicator would skip earlier writes; ✗ under `init --strict` | set the time the clone was made: `dfr config set baseline.cutover_at='<cut over time>'` |
| `cutover_before_stream` | ! | `baseline.cutover_at` is before the Kinesis stream was created; ✗ under `init --strict` | a wrong time: set the clone's; a clone that old: `dfr admin resync --all` once replication is on |
| `start_soon` | ! | under 24 hours left before records a never-read shard needs can expire | `dfr start` now |
| `running` | · | the replicator holds the lease | nothing |
| `init_timeout` | ✗ | start's init did not finish in 30 minutes; it may still run | wait for it, then `dfr check` |
| `check_failed` | ✗ | a check that `dfr start` runs printed no result | `dfr check` |
| `conversion_failed` | ✗ | the 30-second sample found records that do not convert | fix the mapping or the policy; type `force` only to accept them as dead letters |
| `unparseable` | ✗ | records the replicator cannot read as CDC records | they would become dead letters ([h](#h-dead-letters)) |
| `unmapped_tables` | ! | records of tables the cached DSQL catalog does not know | a table made in DSQL after the cut over waits until it is added ([c](#c-adding-and-excluding-tables)) |
| `no_records` | · | no CDC record of a replicated table was read: the conversion was not tried | to try it, write a test row in DSQL, then `dfr run --dry-run --duration 2m` |

**Before the clone** the screens say "not yet" and give the clone's script: this is planned, not a
failure. The commands that need the target refuse with exit 2: `dfr verify`, `dfr shell target`
and the admin verbs `resync`, `checkpoint`, `dlq`, `mapping`, `transactions` and `state`.
`dfr status --tables` exits 3.

```
$ dfr verify
not yet: no clone until the cut over day

next: [admin shell] once the migration's replication has stopped:
    cd ~/dfr-setup && ./dfr-run clone
```

**After the clone, before the first `dfr start`,** `_dfr_meta` is not on the target yet. The
screens say "not yet", with `dfr start` and by when it must run:

```
$ dfr status
UNAVAILABLE  not yet: replication has not started

next: [host] start replication before 2026-12-25 02:47 UTC:
    dfr start
```

### (d) Replication is not running (process_down)

`process_down` (BROKEN): the lease heartbeat is older than `lease.ttl_seconds` (60 s by default).
The lease is a row in `_dfr_meta` that the running replicator renews, so that only one replicator
writes to the target.

`status` says `replication is stopped (since 22:05 UTC)` after `dfr stop`, and
`replication is not running` after a crash or when it cannot tell. Before the first start it is no
failure: `not yet: replication has not started` (exit 3).

Nothing is lost while replication is down for less than the Kinesis retention
([retention](#downtime-tolerance-and-kinesis-retention)). Do what `status`'s `next:` says for how
the unit stopped. If `sentinel` is listed too, read
[i](#i-restart-stop-after-repeated-crashes-sentinel) first.

```bash
dfr start
```

After an EC2 restart, systemd starts the replicator again. The same instance takes the lease over at
once; another instance waits until the lease has gone `lease.ttl_seconds` without a heartbeat
([replacing the host](#replacing-the-host)).

### Replacing the host

Move the replicator to a new EC2 instance, after a lost host or for another instance type.
`_dfr_meta` is on the target, so the new host goes on from the checkpoints.

1. Give the new instance the old one's instance profile (role) and security group. The host's
   policies are on the role, and the target lets the security group in on its port. It must be a
   Session Manager managed node too ([a](#a-infrastructure)).
2. Make sure the old host is stopped (`dfr stop --disable` on it, or the instance stopped): only
   one replicator may write to a target.
3. [host] Install the replicator on the new host ([a](#a-infrastructure), step 1).
4. [host] Restore `config.yaml`, `config.d/` and the environment file from your copies
   ([configuration files](#configuration-files-configd)). They are root:dfr 0640 in
   `/etc/dsql-fallback-replicator/`, and `config.d/` is 0750. `config.d/` holds `50-clone.yaml`
   or `50-access.yaml`, and your `90-local.yaml`. With only the output of
   `dfr config --changed --json`, write each value again with `dfr config set KEY=VALUE`. With
   `password_env`, `dfr config set-password <NAME>` writes each password again.
5. [host] Start it. It waits until the old host's lease expires
   ([d](#d-replication-is-not-running-process_down)):

   ```bash
   dfr start
   ```

   then:

   ```bash
   dfr status --watch
   ```

6. [admin shell] If the admin shell's role has the printed policy, first replace it with the one
   `dfr setup admin-policy` prints on the new host. The old one names the old instance
   ([the admin shell's policy](#the-admin-shells-policy)). Run the bootstrap block
   ([a](#a-infrastructure), step 3) again, with the new instance id. `dfr setup`, typed in a
   terminal on the new host, prints it filled in. The later scripts (the clone's, `stream`,
   `teardown`) then come from the new host.

### (e) Long target outage

`headroom_low` (DEGRADED) and `headroom_critical` (BROKEN): the Safety margin, the time before
changes not yet applied expire from Kinesis, is below 50% or 10% of the retention. Nothing is lost
while the outage is shorter than the retention: the replicator retries the target without a limit,
and Kinesis keeps the records.

**You see:** `UNAVAILABLE  the target does not answer`, with what the replicator last saw (exit 3).

1. Bring the target back, or fix what stops or slows its writes: storage full, read-only after a
   failover, credentials, the target's load ([lag](#lag-canary_lag)). Replication catches up by
   itself.
2. [admin shell] If the margin will not last, raise the retention now
   ([retention](#downtime-tolerance-and-kinesis-retention)): it protects the records still in the
   stream.
3. If it ran out, go to [g](#g-kinesis-retention-exceeded).

**If it stops:** a screen that names Secrets Manager or the host's AWS credentials, not the
target, has its own `next:`, and the replicator retries those the same way. A refused login is no
outage: the replicator tries once more with the credentials read again, then stops, and systemd
restarts it until the restart stop. Fix the secret, or with `password_env` the environment file
([database accounts](#database-accounts)). If `status` then shows `sentinel`, `dfr start` clears
the stop ([i](#i-restart-stop-after-repeated-crashes-sentinel)).

### (f) CDC stream FAILED

A FAILED CDC stream cannot recover. Changes committed in DSQL between the failure and a new stream
never arrive, so every table is reloaded.

1. Read the cause in `status`'s item, and fix it: the role's trust policy, the Kinesis
   permissions, the KMS key or capacity.
2. [admin shell] Create a new CDC stream into the same Kinesis stream. Before the first start,
   steps 3 and 4 are not needed.

   ```bash
   cd ~/dfr-setup && ./dfr-run stream
   ```

3. [host] Accept the new stream and read all it holds:

   ```bash
   dfr admin checkpoint reset --all --to oldest --accept-stream-replaced
   ```

   `oldest` is always correct. To read less, give `--to` a time shortly before the old stream
   failed. Write it as `dfr admin checkpoint` shows a time (`--to '2026-12-03 04:59 UTC'`), or in
   ISO 8601 with `Z` or an offset.
4. [host] Start replication, reload every replicated table while it runs
   ([reloading tables](#reloading-tables-admin-resync)), then verify:

   ```bash
   dfr start
   ```

   then:

   ```bash
   dfr admin resync --all
   ```

   then, once `dfr status` no longer shows `resync_running`:

   ```bash
   dfr verify
   ```

### (g) Kinesis retention exceeded

`headroom_expired` (BROKEN), and in `dfr check` `out_of_retention`, or `never_read_expired` for a
shard never read: records after a checkpoint may have expired from Kinesis. The replicator stops
rather than read on and skip them.

1. [host] Read from what Kinesis still holds:

   ```bash
   dfr admin checkpoint reset --all --to oldest
   ```

   then:

   ```bash
   dfr start
   ```

2. [host] Reload the tables whose changes may be missing
   ([reloading tables](#reloading-tables-admin-resync)), then verify. Which ones is not known, so
   `status` names every table; name fewer (`--tables <tables>`) only if you know.

   ```bash
   dfr admin resync --all
   ```

   then, once `dfr status` no longer shows `resync_running`:

   ```bash
   dfr verify
   ```

After the reset, the retention check counts from it, so the reason goes away.

### Reloading tables (admin resync)

A resync makes tables equal to DSQL while replication keeps running: last-writer-wins keeps any
change newer than the rows it reads. `--tables a.b,c.d` names tables by their DSQL names; `--all`
takes every replicated one.

1. [host] Start it. It runs in the background: a closed terminal does not stop it. In a script,
   `--yes` runs it in the foreground, so the script waits for its result.

   ```bash
   dfr admin resync --tables <tables>
   ```

   **You see:**

   ```
   $ dfr admin resync --tables app.orders
   resync would replace app.orders with DSQL's rows (about 1,000,004 rows);
   replication keeps running
     ! overwrites  every column takes DSQL's value, NULLs included, and the
                   target rows DSQL lacks are deleted: only when DSQL holds the
                   right data

   Type yes to overwrite app.orders on the target (Enter cancels): yes
   running: app.orders is reloading from DSQL in the background

   next: [host] wait until every table is compared:
       dfr status --wait
   ```

   Ctrl-C stops only the wait: the resync goes on in the background.

2. [host] Follow it. `dfr status` shows `resync_running` (DEGRADED: not safe to roll back until it
   ends) with the [time it has left](#reading-status), and `dfr logs --resync` shows its lines.
3. [host] Verify. A table counts as verified only by a match made after its last reload
   ([verification](#verification)), and continuous verification compares the reloaded tables
   first. `dfr verify --tables <table>` verifies one now.

**If it stops:** a resync stopped part way (Ctrl-C, a crash, a reboot) leaves its tables
half-reloaded, and `status` shows `resync_unfinished` (BROKEN). Run the same command again: the
preview says which tables resume. `--restart` starts over.

**Held rows and dead letters.** A table equals DSQL only with no held row and no dead letter. A
resync's dead letters are in `dfr admin dlq` ([h](#h-dead-letters)). They do not count toward
the replicator's `policy.dlq_threshold`, but `status` and `rollback` count them.

| Code | Meaning |
|---|---|
| `resync_incomplete` | the end screen's item for a table with held rows or dead letters: it does not equal DSQL yet. Held rows: the replicator writes them once the UNIQUE value is free. Dead letters: fix the cause, then replay them |

**The watermark table.** A full resync leaves one watermark row per replicated row, kept for the
Kinesis retention plus 8 days. The space is then reused, not returned: `VACUUM FULL` or
`pg_repack` on PostgreSQL, `OPTIMIZE TABLE` on MySQL, in a quiet window.

A resync of `--all` that ends with nothing held and no dead letter also completes a return to
DSQL ([returning to DSQL](#returning-to-dsql-after-a-rollback)).

### (h) Dead letters

A record that cannot be applied goes to the dead-letter queue (`_dfr_meta.dlq`) with its whole
original JSON, and the batch goes on. `dlq_pending` is DEGRADED. At `policy.dlq_threshold` (by
default 10 pending, or, with 1,000 or more records in the last hour, more than 0.1% of them)
replication stops: `dlq_threshold`, BROKEN.

1. [host] List them:

   ```bash
   dfr admin dlq
   ```

2. Fix the cause. A decode or encode error points at the mapping, or at
   `policy.fractional_seconds`, `policy.lossy` or `policy.zero_date`. A target constraint error
   (CHECK, NOT NULL, a type's range) points at the target table.
3. [host] Apply them again through the normal path. A key that already has a newer change is
   skipped, never overwritten.

   ```bash
   dfr admin dlq replay --id 17
   ```

4. [host] If replication stopped on the threshold, start it again:

   ```bash
   dfr start
   ```

5. [host] Once they are settled, delete the replayed ones. A dead letter older than the Kinesis
   retention is the only copy of its record. A pending one purged is a change the target never
   gets: its table counts as not verified until a later match or a reload. Until then,
   `dfr rollback` refuses that table; `--force` accepts it.

   ```bash
   dfr admin dlq purge --replayed
   ```

### Incomplete transactions

`incomplete_tx` (BROKEN): a DSQL transaction had more records than arrived within
`evidence.ledger_open_timeout_seconds` of stream time. Part of it is on the target, part is not.

1. [host] List them, with their tables and first arrival. The list prints the replay of each
   table from a minute before that arrival.

   ```bash
   dfr admin transactions
   ```

2. [host] Run those replays. A record already applied loses to a newer change, so a replay is
   safe. Its form, with a time as in [f](#f-cdc-stream-failed), step 3:

   ```bash
   dfr admin checkpoint replay --table schema.table --since '<time>'
   ```

3. [host] If `dfr status` still shows `incomplete_tx` after them, the records are not in Kinesis.
   Reload those tables ([reloading tables](#reloading-tables-admin-resync)), verify, then
   acknowledge the transactions:

   ```bash
   dfr admin transactions ack --tx <id>
   ```

### (i) Restart stop after repeated crashes (sentinel)

After `policy.crash_loop_limit` (5) fatal exits in a row, the replicator refuses to start
(exit code 3). `status` says `BROKEN  replication is not running: it stopped after repeated
errors`, with the last fatal error as its `✗` row (`sentinel`). A replicator that keeps running
for 10 minutes sets the count back to 0.

1. [host] Find the error: `status`'s `next:` gives a `dfr logs` command with the time of the last
   fatal exit filled in.
2. Fix it: the start clears the stop, so fix the cause first.
3. [host] Start the service again. It asks nothing: it clears the restart stop, then starts
   replication (also at boot):

   ```bash
   dfr start
   ```

   **You see:**

   ```
   $ dfr start
   done: replication is on

   next: [host] wait until every table is compared:
       dfr status --wait
   ```

   Its record (`dfr logs --activity -n 1 --output`) keeps the error that stopped replication and
   that the restart stop is cleared.

   then:

   ```bash
   dfr status
   ```

Each counted exit logs an ERROR event, `the replicator stopped after a fatal error`, and, with an
SNS topic, sends a notice; the last one is titled `restarts suppressed`. The exits that never count,
outages among them, are in [exit codes](#exit-codes).

### Other status reasons

#### Changes not flowing (`canary_stalled`)

`canary_stalled` (BROKEN): a canary that the replicator wrote to DSQL
(`<canary_schema>._dfr_canary`) has not reached the target for `evidence.canary_stall_seconds`
(300 s), and no backlog explains it. Something between DSQL and the target stopped: the target
misses every change since. Check, in order:

1. [host] What the replicator logs, and the shards and their lag: `dfr logs --errors`, then
   `dfr status --verbose`.
2. Whether DSQL still delivers into the Kinesis stream: the CDC stream's metrics in CloudWatch,
   `AWS/AuroraDSQL` `IsImpaired` and `BehindSourceLag`, by `ClusterId` and `StreamId`. A CDC stream
   that is not ACTIVE shows as its own reason ([CDC stream IMPAIRED](#cdc-stream-impaired),
   [f](#f-cdc-stream-failed)).

#### Lag (`canary_lag`)

`canary_lag` (DEGRADED): the replication lag is at least `rollback.lag_threshold_seconds` (5 s). It
is usually a write burst, and it clears when replication catches up. If it lasts, look at the
`CommitSecondsMax` metric and the target's load. Also set `concurrency.workers` to the shard count
you expect at peak: an on-demand stream starts with 4 shards and splits under load. The pool opens
up to `concurrency.workers` + 2 target connections.

`shard_behind` (DEGRADED): one shard is more than the threshold behind the stream tip (Kinesis
`MillisBehindLatest`), even if the canary is not. The canary travels on one shard, so it does not
show a single slow or throttled shard. `status --verbose` shows which one, and `rollback` refuses
until it catches up.

#### Canary writer

`canary_writer` (DEGRADED): the canary row cannot be written to DSQL, so `Lag` shows `not measured`.

- **DSQL is down:** expected, since that is the usual reason to roll back. Decide on the shard lag
  instead ([k](#k-rolling-back-to-aurora), step 3). When every open shard shows `behind 0.0s` in
  `status --verbose`, everything that reached Kinesis has been applied.
- **DSQL is up:** check the DSQL role, `source.database_role`. The instance role needs
  `dsql:DbConnect` (`dsql:DbConnectAdmin` when that role is `admin`), and the DSQL role needs USAGE
  on the canary schema.

`status --verbose` shows these shard states. An open shard is one that is neither closed nor waiting
for its parent.

| Shard | Means |
|---|---|
| `closed (fully consumed)` | read to its end |
| `waiting for parent` | read after its parent |
| `behind <lag>` | its lag now |
| `open` | not measured yet, so not known to be current |
| `not measured (replication down)` | replication is down: its last figure is not the lag now |

`canary_unmeasured` (DEGRADED): replication is on, but no canary has reached the target yet, so the
lag is unknown. Right after the first start it clears within a minute. If it stays, the canary is
written but not delivered: treat it like `canary_stalled`
([changes not flowing](#changes-not-flowing-canary_stalled)).

#### Holds

`hold` (DEGRADED): the target refused a record because another row already has its value in a UNIQUE
constraint that is not the primary key. The record waits in `_dfr_meta.hold` and is retried every 5
to 60 s.

**On a frozen target** nothing retries, times out or replays a hold any more. Find each key with
step 1 below: `raw_json` is the change the target lacks. Decide with the application owner what
its row should be, before the application relies on it.

There are three causes:

- **A change on its way: wait.** The update or delete that frees the value is in a later batch or on
  another shard. The hold clears by itself, though it can last while a shard is behind
  (`canary_lag`, `shard_behind`).
- **A value DSQL accepted twice: it does not clear.** The target has a UNIQUE constraint that DSQL
  lacks, or a MySQL target's collation treats two values as equal (case, trailing spaces). After
  `policy.hold_timeout_seconds` (1 h) the record becomes a dead letter.
- **The freeing change is a dead letter.** Replay it ([h](#h-dead-letters)), and the hold clears.

For a hold that stays:

1. [host] `dfr status --verbose` lists the oldest holds with their target table, key and
   constraint. The full key and the record are in `_dfr_meta.hold` (`table_key`, `pk`,
   `raw_json`). A composite key's values are separated by U+001F, and a key over 640 characters is
   a hash.
2. [host] `dfr verify --tables schema.table --pk <value> --show-values` shows the held row in
   DSQL. The other row has the same value in the constraint's columns.
3. Decide with the application owner. Either change or delete one of the two rows in DSQL: the
   change comes through, and the hold clears on its next retry. Or drop the target constraint, if
   the application no longer needs it: the next retry applies the record.
4. [host] After the timeout, `dfr admin dlq` lists the record as `unique_conflict_timeout`. Fix it
   as in step 3 first, then replay it: `dfr admin dlq replay --id 17` ([h](#h-dead-letters)).
   Timed-out holds count toward `policy.dlq_threshold`: with many of them, fix the duplicates
   before the timeout.

#### CDC stream IMPAIRED

`stream_impaired` (DEGRADED): DSQL cannot deliver a record into the Kinesis stream. It retries that
record, keeps delivering the others, and returns the stream to ACTIVE once the cause is fixed. If it
lasts beyond DSQL's failure threshold, the stream FAILS ([f](#f-cdc-stream-failed)). Fix what the
reason's error code names:

| Error | What to fix |
|---|---|
| `KINESIS_THROUGHPUT_EXCEEDED` | the Kinesis stream's capacity |
| `ROLE_ACCESS_DENIED` | the CDC role's trust policy: DSQL must be able to assume it ([IAM least privilege](#iam-least-privilege)) |
| `KINESIS_ACCESS_DENIED` | the CDC role's policy: `kinesis:PutRecord` and `kinesis:PutRecords` on the stream |
| `KINESIS_KMS_ACCESS_DENIED` | the Kinesis stream's KMS key: the CDC role needs `kms:GenerateDataKey` on it through Kinesis |
| `KINESIS_OVERSIZE_RECORD` | the stream's largest record, in the admin shell: `aws kinesis update-max-record-size --stream-arn <arn> --max-record-size-in-ki-b 10240` |
| `CLUSTER_CMK_INACCESSIBLE` | the DSQL cluster's customer managed KMS key, which DSQL can no longer use: enable it, or restore its key policy |

#### Verification

The replicator compares every replicated table with DSQL once per `verify.interval_seconds` (1 h).
`rollback` trusts a table only once it is verified, by the rules under **How a match is recorded**
below.

**`verify_incomplete`** (DEGRADED): a target key does not map back to one DSQL key, so verify cannot
search that table for target rows DSQL lacks. The key's type can cause it: a DSQL `text` key stored
in a fixed-length `CHAR` column drops trailing blanks. One value can too: a key DSQL cannot have,
such as `1.5` in an integer key. Such a row is most likely one only the target has. The table gets
no new match, but it is not a mismatch. `rollback`'s `verified` check fails it.

**To clear it**, make the key map back, then verify again:

- Change the target column to a type that keeps the value (`VARCHAR` instead of `CHAR`), then run
  `dfr admin mapping refresh`.
- Or remove the target rows the reason names. `dfr admin resync --tables schema.table` copies DSQL's
  rows, but it stops before removing rows DSQL lacks, for the same reason.
- Otherwise compare the target's keys with DSQL's by hand, for example from an export of both key
  lists. Then accept the check with `--force`.

`verify` prints `cannot tell: 1 table cannot be searched for target rows DSQL lacks` (exit 3), with
the reason in that table's `✗` row; its record (`dfr logs --activity --grep verify -n 1 --output`)
has `target rows DSQL lacks cannot be searched for: <reason>; no match is recorded`. After the
replicator restarts, it finds such a table again only when the round reaches it. Until then
`rollback` can pass `verified` for one that matched before: `dfr verify --tables schema.table` or
`rollback --verify` gives the reason at once.

**`verify_mismatch`** (DEGRADED): tables differed from DSQL at their last verification; the reason
names them. When the screen says they differ `only in rows replication never wrote`, replication
is fine and waiting changes nothing: those rows differ since before the cut over, as when DSQL and
the target started with different data (a column the migration left out, NULL in DSQL). Decide
with the application owner which side is right, table by table. `dfr verify --tables schema.table`
names the columns that differ, its record (`dfr logs --activity --grep verify -n 1 --output`) has
sample keys, and `dfr verify --tables schema.table --pk <key> --show-values` shows one row on both
sides. Where the target is wrong and DSQL right, `dfr admin resync --tables schema.table` makes
the table equal to DSQL: it replaces the target's rows with DSQL's, NULLs included, and deletes
the rows DSQL lacks, so only then. Where DSQL is wrong, fix it there, and the fix replicates.
Until a table matches, a rollback refuses it, and on a rollback day `force` accepts it, recorded
with the rollback. When the screen says `including N rows replication wrote` or
`in rows replication may have written`, the difference may still be on its way: once DSQL has had
no writes for five minutes and `dfr status --verbose` shows every open shard `behind 0.0s`, compare
it again with `dfr verify --tables schema.table --wait-for-replication`; one that
`differs: still …` names is real, and the same decision follows.

**`not_verified`** (DEGRADED): tables have no verification result yet, in the first round or after a
reload, so a rollback refuses them. Nothing is wrong: `dfr status --wait` waits until every table is
compared. Line 1 counts them, and says until when the round waits for a re-check
(`re-checking at 22:03 UTC (1 of 7 done)`). It sends no notice and does not raise the
`VerdictLevel` metric. A later round of tables that matched stays READY. With `verify.enabled: false`
nothing compares them: run `dfr verify` while DSQL is up.

**`verify_stale`** (DEGRADED): a table was not verified for 24 hours, or tables are still not
verified 24 hours after the first round started. A later reload or checkpoint reset starts the 24
hours again; before any round, the first `init` does. The usual causes are DSQL out of reach,
replication always behind, or a re-check inconclusive round after round (below). Run `dfr verify`
while DSQL is up.

**`verify_failing`** (DEGRADED): comparing a table failed three times in a round while DSQL and the
target answered, so the round went on without it. Run `dfr verify --tables schema.table` to see
the whole error; fix that, then run it again. The reason clears once the table is verified.

**`verify_down`** (DEGRADED): the verification process, a child of the replicator, is not running
after 3 restarts or for 10 minutes. No table is verified again until it runs, but replication is not
affected. Fix what `dfr logs --errors` shows, then run `dfr stop` and `dfr start`.

**How a match is recorded.**

- Continuous verification records a difference only after a re-check about five minutes later
  (the round compares the other tables meanwhile), once every shard has applied everything up to
  then. A row that replication changed since was on its way, and is not recorded.
- `dfr verify --wait-for-replication` and `rollback --verify` do not re-check. Run them only when
  DSQL is quiet: nothing has written to DSQL for five minutes, and `status --verbose` shows every
  open shard `behind 0.0s` ([canary writer](#canary-writer) says what the shard states mean).
- A re-check that cannot tell a difference from lag records nothing, and the next round checks the
  table again. From the second such round in a row the log warns
  `verification of a table stays inconclusive`. Look for a shard that stays behind
  (`status --verbose`), holds, or a table that changes too often to compare.
- A match counts only when it was made after the table's last reload by `admin resync`, the last
  `dfr admin checkpoint reset`, and any purge of its pending dead letters ([h](#h-dead-letters)). A
  table being reloaded, or left half-reloaded, is not verified
  ([reloading tables](#reloading-tables-admin-resync)).
- A match needs a pass over the whole table in both directions: every DSQL row compared with the
  target, and every target key looked up in DSQL. A pass that skips the second records no match, but
  the differences it finds still count. `verify --skip-extra-rows` is such a pass, for a quick look:
  its line 1 reads `done: 7 tables have no missing or different rows; no match is recorded`. In its
  record (`--verbose`) each table line reads `no missing or different rows · extra not checked`, and
  the verdict of `--json` ends `extra rows not checked, so no match is recorded`. A table with
  `verify_incomplete` gets only such passes.

**Settings.**

- A round compares one table after another, row by row, so on a large database it can take hours,
  longer than `verify.interval_seconds`. The next round starts that long after a round ends. To
  verify one table sooner, run `dfr verify --tables schema.table` while replication is on.
- The comparison runs in a child process of the replicator (`verify.isolation: process`). On a host
  with a single vCPU, `verify.isolation: thread` keeps it inside the replicator.
- `verify.enabled: false` turns continuous verification off. Then only `dfr verify` or
  `rollback --verify` verifies the tables, and both need DSQL. Until one has, status is DEGRADED with
  `not_verified`; with `verify_stale` once 24 hours have passed, or once a match is older than that.
  Leave it on unless DSQL cannot take the reads.

#### LWW skip ratio

`lww_anomaly` (DEGRADED): more records than usual were skipped as older than the target's row. It is
expected after a checkpoint reset or a dead-letter replay, which the activity log shows
(`dfr logs --activity`). Otherwise look for a second replicator on the same stream.

#### Inactive replication slots

`inactive_slots` (DEGRADED), Aurora PostgreSQL only: a replication slot without a consumer, often
left by the migration's forward CDC, keeps WAL until the storage fills and the cluster turns
read-only. The replicator's writes make it fill faster. Drop the slot once nothing reads it:
`status` prints the command with its name. With `target.existing`, the slot may be another
consumer's, so `status` prints no command: ask the database's owner.

#### Record balance

`record_balance` (BROKEN): a received record has no recorded outcome. This is a replicator bug. Keep
the logs and the output of `dfr status --json`, and report it in a GitHub issue with what
`dfr --version --verbose` prints ([crash files](#crash-files)).

#### Stale status

`status_stale` (DEGRADED): the replicator holds the lease but has not refreshed its status document
for 3 minutes, or has written none 3 minutes after it started. Its supervisor jobs are failing or
stuck: read the logs. The watchdog stops a stuck replicator after `concurrency.watchdog_seconds`
(5 min), and systemd restarts it.

### (j) Upgrading the replicator

The first `dfr start` after an upgrade can migrate `_dfr_meta`, one way: an older version cannot
read it after, and `dfr start`'s preview says so and asks before anything changes. When `dfr`
then says `install the build that wrote it`, check that newer build out again and install it
(step 2).

**Read the release notes first:** the messages of the commits since your build, each with its
"Before you upgrade" list when it has one. `dfr --version` names your build's commit
(`(commit 1111aaa)`), and `git -C ~/dfr fetch`, then `git -C ~/dfr log 1111aaa..@{u}` lists the
commits since. With `(commit not recorded)` (`(build unknown)` from an older build), read the
repository's history.

**To pin a release**, once the repository has release tags (`git -C ~/dfr tag -l 'v*'`), install
with `git clone --branch vX.Y.Z <repository> ~/dfr`. Upgrade with
`git -C ~/dfr fetch --tags && git -C ~/dfr checkout vX.Y.Z`, as the checkout's owner. Until then
`git -C ~/dfr pull` takes the default branch's newest commit, which is no release: note the commit
on `install.sh`'s first line.

1. [host] Let a resync running in the background end (`dfr status` shows it), then stop
   replication:

   ```bash
   dfr stop
   ```

2. [host] Get the new version as the checkout's owner (or check out a release's tag, above), then
   install it. With a bundle, run the new bundle's `install.sh`.

   ```bash
   git -C ~/dfr pull
   ```

   ```bash
   sudo sh ~/dfr/deploy/install.sh
   ```

   **You see:**

   ```
   $ sudo sh ~/dfr/deploy/install.sh
   done: installed 0.1.0, commit 7f3e2a1

   next: [host] start replication again:
       dfr start
   ```

   Its log says which way the build changed (upgraded, downgraded, changed to another build or
   reinstalled) and, for a build with a newer `_dfr_meta` schema, that its init migrates it, one
   way; `dfr start` shows that change and asks first.

   A build whose schema is older than the installed build's is refused before anything is installed
   (exit 1):

   ```
   $ sudo sh ~/dfr/deploy/install.sh
   refused: this build's _dfr_meta schema 1 is older than the installed 2

   next: [host] read what to do:
       dfr help Upgrading the replicator
   ```

   On a target the installed build started, this build's `dfr start` refuses its `_dfr_meta`:
   install a build with schema 2 or later. Only when the installed build never started on this
   target, run the install again with `--allow-older-schema` added.

   An upgrade replaces the unit, and keeps one you edited as
   `/etc/systemd/system/dsql-fallback-replicator.service.dfr-old`: put unit edits in a drop-in
   (`sudo systemctl edit dsql-fallback-replicator`), which an upgrade never touches.

3. If the release notes say a command now asks, give it `--yes` where your scripts call it
   ([read-only and write commands](#read-only-and-write-commands)).

4. [host] Check what the start would meet, without changing anything, then start:

   ```bash
   dfr check
   dfr start
   ```

   After a rollback (the target is frozen), `dfr start` refuses: run `dfr init` alone, which shows
   the migration and asks, and stop there.

5. [host] After an upgrade, run `dfr` alone before any admin-shell step. While the admin shell's
   tools are older than the host's, it first gives a block to write the admin shell's tools again:
   its last `if` runs `DFR_TOOLS_ONLY=yes bash dfr-prepare.sh`.

6. [host] See the verdict:

   ```bash
   dfr status
   ```

---

## Rollback

### (k) Rolling back to Aurora

A rollback cannot be undone: from then on the target belongs to the application. Its checks end in
a trust report, what dfr knows of the target it would hand over: its record keeps it with every
check and the plan (`dfr logs --activity -n 1 --output`). A rollback loses what DSQL
committed within the lag (the RPO), what it committed after the freeze, and the rest of the
transactions in flight.

**Before the application writes to the target** (the done screen's `!` row), set its
backup retention, readers (Aurora replicas) and monitoring as for the original. Turn its deletion
protection on too, unless `dfr setup clone` made it: then it is on already. On a database dfr did
not make (`target.existing`), dfr changed none of its settings: check them with its owner.

1. [host] Look at the current state:

   ```bash
   dfr status
   dfr rollback --dry-run
   ```

2. Stop the application's writes to DSQL, if DSQL still takes them: every change committed in DSQL
   after the freeze stays there. The `writes` check fails while they still arrive, and says when it
   passes.
3. [host] Wait until the lag converges and nothing is pending: `dfr status --wait` ends at READY
   once every table is verified. To verify with `dfr rollback --verify`, first wait until DSQL is
   quiet ([verification](#verification)). If DSQL is down, `Lag` shows `not measured` and
   READY never comes. Watch `dfr status --watch --verbose` instead, until every open shard shows
   `behind 0.0s` with replication on ([canary writer](#canary-writer)). The rollback then needs
   `force`.
4. [host] Roll back, in a terminal:

   ```bash
   dfr rollback
   ```

   It runs the checks (one live line), then shows what it would change, with a `✗` row for each
   check that fails. It asks why (recorded with the rollback), then one word: `rollback` when the
   checks are clean, `force` when a `✗` check fails:

   ```
   $ dfr rollback
   would change in us-east-1, account 111122223333 (cannot be undone):
     database     app-fallback becomes the application's
     replication  frozen; what DSQL commits after that stays in DSQL
     trigger      app.trg_audit created again

   Why do you roll back? (recorded with the rollback): DSQL incident INC-1
   Type rollback to hand the database over (Enter cancels): rollback
   done: app-fallback is the application's database now
     ! before it takes the load, set backup retention, readers, monitoring

   next: once it is ready, point the application at this writer endpoint:
       app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
   ```

   While a check fails, the word is `force`:
   `Type force to roll back although the ✗ checks fail (Enter cancels):`. Its end adds one `✗` row
   with what force accepted:
   `✗ accepted with force: 3 tables not verified, 3 that differ from DSQL`. An empty reason is
   asked once more; a second one, or anything but the word, changes nothing:

   ```
   cancelled: nothing changed (got an empty line, not a reason)

   next: [host] to go ahead after all, run it again:
       dfr rollback
   ```

   `force` accepts a failing check, and the acceptance is recorded with the rollback. Two things
   `force` never accepts. One is a target that is not the cluster the first init recorded: point
   `target.host` at the clone, or at the database's writer endpoint with `target.existing`. The
   other is a check that got worse right before the freeze: run `dfr rollback` again, and decide on
   what it shows then. A target the server cannot tell from another cluster (`target_unsure`) needs
   `force`: check `dfr config target.host` first.

   After the word, in this order, it:
   - freezes replication: the replicator stops with exit code 4 and is not restarted, and the final
     holds, dead letters and incomplete transactions are recorded;
   - advances AUTO_INCREMENT, and the sequences the replicated columns own, past the replicated
     keys ([others are yours](#before-you-adopt-it));
   - creates again the MySQL triggers init saved: on a clone as the rollback account, so their
     DEFINER changes ([database accounts](#database-accounts)); on `target.existing` each as its
     own definer; with `rollback.restore_triggers: false` it prints them for a DBA instead;
   - records every action, the reason and who ran it in `_dfr_meta.cutback_log`.

   The other forms, `--apply`, a pipe and `--json`, are in
   [read-only and write commands](#read-only-and-write-commands). A script gives the flags and
   `--yes`, and is asked nothing (this line is a script's; in a terminal, type `dfr rollback`):

   ```bash
   dfr rollback --apply --yes --reason "DSQL incident <ticket>"
   ```

   **If it stops:** `stopped at <step>: replication stays frozen` (`cutback_unfinished` in
   `status`) means a step after the freeze failed. Sequences or triggers may not be ready, so the
   application's first writes could collide on keys. Fix the cause and run `dfr rollback` again
   before you move the application: it shows what is left, asks, and skips the completed steps.
5. [host] Once `dfr status` shows `FROZEN  rollback completed at <time>`, keep replication off at
   boot (`dfr` alone gives this step too):

   ```bash
   dfr stop --disable
   ```

   Then make the target production-ready (above), and point the application at its writer endpoint,
   the one under the rollback's `next:` (`target.host`). systemd shows the unit `inactive (dead)` with `status=4`, or
   `status=4/NOPERMISSION`: exit code 4 is a clean stop, not a failure.

**After the rollback.** Keep `_dfr_meta`: its freeze stops a replicator started by mistake from
writing DSQL's changes over the application's data. Never unfreeze the target to drop `_dfr_meta`:
an unfrozen target with its checkpoints and a passed init replicates again on the next `dfr start`.
To go back to DSQL later: [returning to DSQL](#returning-to-dsql-after-a-rollback). Once the
fallback is no longer needed: [m](#m-taking-the-fallback-down).

#### Orphans in the rollback checks

The target's foreign keys are not enforced while replicating, and DSQL enforces only those created
there too. So `rollback` scans every foreign key of the replicated tables for child rows without a
parent. For a key DSQL does not enforce, it asks DSQL about each sample:

| Finding | What it means |
|---|---|
| `orphan in DSQL too` | the application wrote it, not replication: the check only warns (`!`) |
| `parent exists in DSQL` | the parent is not applied yet: wait until the lag is 0; if it stays, verify the parent table, then `admin resync --tables` |
| `row not in DSQL` | the child's delete is not applied yet: wait until the lag is 0 |

With more orphans than samples (20 per key), the rest are not looked up. The check then only warns
if both tables matched DSQL at a recent last verification, with nothing changed since
([verification](#verification)). Otherwise the check fails, and names what is missing and what to
run.

### Returning to DSQL after a rollback

A frozen target stays frozen until you return to DSQL on purpose, in a new migration: the
application's writes leave no watermark, so DSQL's changes would overwrite them.

First stop the application's writes to Aurora. Then migrate the target's data into DSQL with your
migration tool: dfr does not do this. Only then move the application back to DSQL. The resync in
step 2 overwrites the target with DSQL's rows and deletes those DSQL lacks: what the application
wrote to Aurora after the rollback is lost unless it is in DSQL by then.

1. [host] Forget the old replication state, then lift the freeze. Each previews and asks, so run
   one block at a time. The reset ends `done: the replication state is empty`, with
   `next: [host] lift the freeze, which prints the way back to DSQL:`. `unfreeze` also asks your
   reason, and records it with who ran it:

   ```bash
   dfr admin state reset
   ```

   then:

   ```bash
   dfr admin state unfreeze
   ```

   **You see:** after its warning, the first step back, with the time of the unfreeze:

   ```
   done: unfrozen; replication may resume only after a resync from DSQL

   next: [host] rebuild the target from DSQL, starting with its baseline:
     -- copy from here: 2 lines -----------------------------------------------
       dfr config set baseline.mode=snapshot baseline.start=at-timestamp \
         baseline.cutover_at=2026-12-05T10:00:00Z
     -- to here ---------------------------------------------------------------
   ```

2. [host] Run it as printed, then, one at a time: `dfr init`, `dfr start`,
   `dfr admin resync --all` and `dfr verify`. `dfr` alone gives the next of them at each point, and
   the unfreeze's record holds them all (`dfr logs --activity -n 1 --output`). After a
   `dfr admin state drop`, `dfr start` refuses with the first of the same steps
   (`refused: the replication state of this target was dropped`). The resync loads every table
   from DSQL while replication is on ([reloading tables](#reloading-tables-admin-resync)). Until an
   `--all` resync has finished with nothing held and no dead letter left, `status` shows
   `resync_required` (BROKEN) whenever no resync runs.
3. [host] Once `dfr verify` has matched, wait for READY ([reading status](#reading-status)) before
   you count on the fallback again.

### (l) Rollback dry run

A rollback that was never tried cannot be trusted. `status` adds the note `dry_run_overdue` when the
last dry run is older than `rollback.dry_run_reminder_days` (30), counting from the first init if
there has never been one.

1. [host] Run it. It runs every check of a real rollback, and makes the trust report and the plan.
   It records one `dry_run` row in `_dfr_meta.cutback_log`, whatever its verdict: that row clears
   the reminder. It changes nothing else, and asks nothing:

   ```bash
   dfr rollback --dry-run
   ```

   **You see** (exit 0):

   ```
   $ dfr rollback --dry-run
   dry run: a rollback would go ahead (every table matches DSQL)

   next: [host] only on a rollback day, once the application stops writing:
       dfr rollback
   ```

   A dry run that would be refused (exit 1) says so on line 1, with a `✗` row for each check that
   fails and `next:` with what clears the first:

   ```
   $ dfr rollback --dry-run
   dry run: a rollback now would be refused (6 of 7 tables not proven equal)
     ✗ 3 tables are not verified yet (verification is running)
     ✗ 3 tables differ from DSQL, only in rows replication never wrote

   next: [host] wait until every table is compared:
       dfr status --wait
   ```

   It may run while the application still writes to DSQL: the dry run does not count those writes
   against it, and its screen leaves them out (its record and `--verbose` show the `! writes`
   check). A real rollback refuses on the same writes, a `✗` row in its preview
   ([k](#k-rolling-back-to-aurora), step 2), and with `--json` the item says so:
   `"on_apply": "fail"`.
2. Read the result with the team. Its record (`dfr logs --activity -n 1 --output`), or
   `dfr rollback --dry-run --verbose`, shows every check, the trust report and the plan.
3. Practice steps 2 to 5 of (k) on a staging copy if you have one, including pointing the
   application at Aurora.
4. [host] Keep `dfr rollback --dry-run --json` with your operations records. Monitor the
   `dry_run` block of `dfr status --json` (`last_at`, `days_ago`, `never`), not the dry run,
   which adds a row.

---

## Decommissioning

### (m) Taking the fallback down

When DSQL is stable and the fallback is no longer needed, take it down in two parts, host first:
the host part needs the target, DSQL and the policies that the AWS part deletes. Before the
clone, the same two parts undo the preparation.

1. [host] The host part:

   ```bash
   dfr teardown
   ```

   Without a rollback it first asks
   `the clone app-fallback: keep it, or delete it with the fallback?` and
   `Type delete to delete it too (Enter keeps it):`, where Enter keeps it. Then it previews the
   host part and asks. After a rollback the clone is the application's database, and it asks only:

   ```
   would take the fallback down (cannot be undone):
     stop    replication, and keep it off at boot
     drop    _dfr_meta on the clone, with the freeze record
     drop    the DSQL canary
     stays   the clone app-fallback (the application's database)
     stays   the original app, the DSQL cluster

   Type teardown to take the host part down (Enter cancels): teardown
   ```

   With `delete` typed, a `delete  the clone app-fallback, in the AWS part` row comes before what
   stays. Without a rollback, no MySQL trigger init saved and dropped was created again: the drop
   row says `_dfr_meta on the clone, with 1 saved trigger definition`, and a kept clone's stays row
   `the clone app-fallback, without that trigger`. The word covers that drop too, and the record
   keeps each definition's statement, for the owner. The full plan of both parts is in the record
   (`dfr logs --activity -n 1 --output`).

   **You see:**

   ```
   done: the host part is taken down

   next: [admin shell] delete the AWS resources:
       cd ~/dfr-setup && ./dfr-run teardown
   ```

   Before the clone, line 1 reads `done: the host part is taken down (no clone was made)`, and the
   preview `would take the preparation down (no clone was made):`. The final status and trust
   report are in `/var/lib/dsql-fallback-replicator` (`final-status.json`,
   `final-trust-report.json`). Anything but the word changes nothing:
   `cancelled: nothing changed (got an empty line, not teardown)`, then `dfr teardown` to run it
   again.

   A DSQL canary that another replicator on the DSQL cluster still writes is kept: drop it with the
   last replicator there. If the AWS part (step 2) shows `! the host part did not drop the DSQL
   canary` under its done line (DSQL did not answer, or a statement failed), then, as admin in
   DSQL, run `SELECT written_at FROM <canary_schema>._dfr_canary` twice,
   `evidence.canary_interval_seconds` plus 5 seconds apart (15 seconds by default). If the value
   changed, another replicator writes it: keep it. Otherwise run
   `DROP TABLE <canary_schema>._dfr_canary`, then `DROP SCHEMA <canary_schema>` only if nothing
   else is in it.
2. [admin shell] The AWS part:

   ```bash
   cd ~/dfr-setup && ./dfr-run teardown
   ```

   It checks that this shell's AWS credentials are for the fallback's account, reads what is there
   under one live line, then lists each delete by its kind and exact name and asks for `teardown`.
   With the clone to delete (`delete` typed in the host part):

   ```
   would delete 7 in ap-northeast-2, account 111122223333 (cannot be undone):
     DSQL CDC stream  v5ukdqys32mrnxr6gskqf23iza
     Kinesis stream   dfr-cdc
     CDC role         dfr-dsql-cdc-a1b2c3d4
     host policy      dsql-fallback-replicator-a1b2c3d4
     host policy      dsql-fallback-replicator-target-a1b2c3d4
     clone            app-fallback (deletion protection off first)
     final snapshot   app-fallback-dfr-final-20261204 (kept, billed)
     parameter group  dfr-a1b2c3d4
     stays            the original app, the DSQL cluster

   Type teardown to delete them (Enter cancels): teardown
   done: the fallback is taken down (7 deleted, 14m 47s)
     left  final snapshot app-fallback-dfr-final-20261204 (billed)
     left  the host i-0123456789abcdef0 (running)
   ```

   While it deletes, one line shows the step and how many of the deletes are done
   (`◌ deleting the clone (5 of 7 done), 9m 2s · safe to Ctrl-C`). Line 1 of the end counts what it
   deleted (`7 deleted`, as many as `would delete 7` when nothing is kept), with the run's total
   from a minute on. Each `left` row is now yours: the final snapshot bills until you delete it.
   What was not there, the values and every step are in `~/dfr-setup/teardown.log`. Anything but the
   word changes nothing: `cancelled: nothing changed (got an empty line, not teardown)`, then
   `next: [admin shell] to go ahead after all, run it again:` with the same line. Without a terminal
   it is a dry run (exit 2) whose run line has `TEARDOWN=yes`.

   It deletes in this order, skipping what is not there:

   | Deleted, in this order | Kept when |
   |---|---|
   | the CDC streams into the Kinesis stream | one delivers into another Kinesis stream |
   | the setup stack `dfr-setup-<h8>` of the CloudFormation form | - |
   | the Kinesis stream | - |
   | the CDC role `dfr-dsql-cdc-<h8>` and its policy | something dfr did not put there is attached to it |
   | the host's policies `dsql-fallback-replicator-<h8>` and `dsql-fallback-replicator-target-<h8>` | - |
   | the clone, when the host part was told to delete it, with a final snapshot `<clone>-dfr-final-<yyyymmdd>` | no `target.clone_of`, or no tag `dfr:fallback-of=<original>` on the clone |
   | the clone's security group `dfr-fallback-db-<clone>` and, for MySQL, the parameter group `dfr-<h8>` | a database still uses it |

   It deletes nothing made after the host part ended, by the host's clock: keep that clock right
   (chrony does), or a newer resource could pass as older. One such resource, or one whose time
   cannot be read, stops every delete before the question:
   `refused: another preparation uses these names`, each under a `! kept: …` row with its creation
   time, exit 1. See
   [getting started, When the teardown script refuses](getting-started.md#when-the-teardown-script-refuses).

   **If it stops:** line 1 says where and why, with what is done and what is left to do:

   ```
   stopped at the clone: this shell's AWS credentials expired (12m 47s)
     done   5 of 7 deleted; AWS goes on deleting the clone
     to do  parameter group dfr-a1b2c3d4

   next: [admin shell] renew this shell's AWS credentials, then run it again:
       cd ~/dfr-setup && ./dfr-run teardown

   details: ~/dfr-setup/teardown.log
   ```

   Run again, it finishes what is left: it previews
   `would finish the teardown started 03:22 UTC (6 of 7 done):` with the rows left, asks
   `Type teardown to delete it (Enter cancels):`, and its end counts the whole job
   (`done: the fallback is taken down (7 deleted)`) and names the first run's final snapshot in a
   `left` row. It keeps where it is in `~/dfr-setup/dfr-teardown.state` until done. A consumer
   registered on the Kinesis stream, another reader's, makes AWS refuse its delete.
   `aws kinesis list-stream-consumers --stream-arn <arn>` names it: deregister it, then run the line
   again.

   A new fallback on this host: the guide's Taking the fallback down, 4.
3. [admin shell] The SNS topic of the replicator's notices, `~/dfr-setup` and a deleted clone's
   final snapshot `<clone>-dfr-final-<yyyymmdd>` are yours to delete: the guide's Taking the
   fallback down, 3.
4. Database roles and accounts, only if you made them (`dfr setup sql`). In DSQL as admin, revoke
   what `dfr setup sql` granted the dedicated `source.database_role`, then `DROP ROLE`; there is
   none when it is `admin`. On the target, drop `dfr_run` and `dfr_admin`, on the clone you keep
   and on the original.
5. [host] Remove dfr from the host, or terminate the host, only once the AWS part ended with
   `done: the fallback is taken down` (`dfr` alone then says the same). Copy what you need first:
   `teardown.json` and the final reports are in `/var/lib/dsql-fallback-replicator`, the activity
   log in `/var/log/dsql-fallback-replicator`. The environment file holds the passwords. dfr has no
   uninstall command:

   ```bash
   sudo systemctl disable --now dsql-fallback-replicator   # dfr teardown already stopped it
   sudo rm -f /etc/systemd/system/dsql-fallback-replicator.service /usr/local/bin/dfr
   sudo rm -rf /etc/systemd/system/dsql-fallback-replicator.service.d
   sudo systemctl daemon-reload
   sudo rm -rf /opt/dsql-fallback-replicator
   sudo rm -f /etc/dsql-fallback-replicator/env
   sudo rm -rf /etc/dsql-fallback-replicator /var/lib/dsql-fallback-replicator /var/log/dsql-fallback-replicator
   sudo userdel dfr
   ```

   Remove `/etc/sudoers.d/dfr-operators` too, if you wrote one
   ([access and sudo](#access-and-sudo)).
   Remove python3.11 and the SQL clients (`postgresql17`, `postgresql16` or `mariadb1011`) only if
   `install.sh` installed them and nothing else on the host uses them.
6. [admin shell] The clone you kept and the original are yours: dfr deletes neither. Turn the
   clone's deletion protection off before you delete it.

**With an existing database** (`target.existing`), both parts take the replicator off it, and
never delete, stop or change the database
([using an existing database](#using-an-existing-database)).
The accounts made for dfr stay: the done screen says so in a `!` row, and its record
(`dfr logs --activity -n 1 --output`) holds the statements that drop them, for the database's
owner.

**Another configuration**, such as a rehearsal's, is taken down as
[rehearsal before the cut over](#rehearsal-before-the-cut-over), step 7, says, never with
`dfr teardown`.

---

## Read-only and write commands

A command that only reads changes nothing: not the target, DSQL, AWS, the configuration, the
environment file, `_dfr_meta` or the state directory. It writes only its line in the host's
[activity log](#activity-log) and, on a bug in dfr, a [crash file](#crash-files). Every change is
made by a command whose name says the action. In a terminal most show what they will change and
ask for a word, and scripts give `--yes`.

| Class | Commands |
|---|---|
| read-only | `dfr` alone; `status`, `check`, `logs`, `config`, `setup` (it only prints), `configure --example`, `verify --pk`, `run --check`, `run --dry-run`; the admin listings `admin dlq`, `admin transactions`, `admin checkpoint`, `admin mapping export` |
| reads by default, not enforced | `dfr shell target` and `dfr shell dsql` without `--write`: a guard against mistakes, not a security boundary ([SQL shells](#sql-shells)) |
| write: shows, then asks | `configure`, `config set`, `config set-password`, `init`, the first `start` (and one whose init changes `_dfr_meta` one way), `stop`, `rollback`, `teardown`, `dfr run` in a terminal, `run --reset-crash-limit`, every other admin command, and `./dfr-run` in the admin shell |
| write: asks nothing | `verify` (it compares and records each table's result), a later `start` (`dfr stop` undoes it), `rollback --dry-run`, `rollback --verify`'s comparison, and `shell --write`, whose one line says where it writes |
| machine | `dfr run` under systemd, the clone script's `config set --by setup-clone`, a background resync's unit |

**The guard.** A read-only command's connections to the target and DSQL are read-only, so the
servers refuse a write. A file write or a process start outside a short allow list is refused,
and so is every AWS call but `Describe*`, `Get*` and `List*`. Such a refusal is a bug in dfr:
report it ([crash files](#crash-files)).

**Help.** `dfr --help`, a command's `--help`, `dfr help TOPIC` and `dfr --version` without
`--verbose` read no configuration, ask nothing of AWS or a database, and write nothing, not even
an activity line. They run as you, without sudo, so they work from an account that may not use
sudo. `dfr help TOPIC` shows a section of the guides or this runbook, from the copy installed on
the host (`/opt/dsql-fallback-replicator/docs`). TOPIC is a title as a screen cites it, or a
heading copied whole: `dfr help 'runbook, CDC stream FAILED'`,
`dfr help '(m) Taking the fallback down'`.
A runbook letter works too (`dfr help m`), and so does a code of its tables: `dfr help no_clone`
prints that code's rows. A topic that names nothing exits 2 and names the closest titles.

**In a terminal**, a write command that asks shows what it changes, then asks `Type <word> to …:`.
The answer counts only when it is typed after the question shows. Anything else, Enter included,
changes nothing and says what it got, `cancelled: nothing changed (got an empty line, not <word>)`,
with exit code 0 (`dfr rollback`: 1 when a check fails), then
`next: [host] to go ahead after all, run it again:` with the same command. The word is `yes`,
except:

| Command | Word |
|---|---|
| `dfr rollback` | after its reason, `rollback` when the checks are clean, `force` when a `✗` check fails (force accepts what the `✗` rows list) |
| `dfr teardown` | `teardown`; for its clone, `delete`, where Enter keeps the clone and goes on to the preview |
| `dfr admin dlq purge` | `purge` |
| the first `dfr init` or `dfr start` on `target.existing` | the database's identifier |
| `dfr config set-password NAME` | none: it asks for the password twice, and never reads it from a pipe |

A start whose sample found records that do not convert is refused; `dfr help conversion_failed`
says how `dfr start --force` accepts them. A `dfr start` stopped after its init passed says
`init's changes are made`. `dfr rollback --dry-run`, `dfr verify` and a later `dfr start` ask
nothing, in a terminal or without one: the dry run changes neither data nor replication state and
records its audit row ([l](#l-rollback-dry-run)), verify records each table's result, and
`dfr stop` undoes a start.

**Without a terminal** (a script, cron, SSM Run Command), a write command that asks changes
nothing without `--yes`. Its line 1 is `dry run: nothing changed (no terminal to ask in)`, then
the preview's rows and `next:` with the same command and `--yes`, marked confirmed. It exits
**2**, so that a script, an `&&` chain or SSM, which shows exit 0 as Success, never reads a
preview as done. A pipe on standard output counts as no terminal
(`dfr teardown | tee teardown.txt`, whose line 1 ends `(stdout is a pipe, not a terminal)`): run
it without the pipe to be asked. `dfr rollback` without a terminal is its recorded dry run
([l](#l-rollback-dry-run)).

`rollback --apply` is the exception. Run with no terminal at all, as by SSM or cron, it rolls back
at once, `--yes` or not. Typed at a terminal with its output piped, or with `--json`, it is refused
without `--yes` (exit 2).

The rollback's script form is `--apply --yes --reason "…"`. A command printed for a person, on a
screen or in this runbook, never carries `--yes`: copied, it shows and asks.

Old names still run through the 0.x releases, and each names its new command on standard error.

## Access and sudo

**What the account needs** is full sudo with `SETENV`, as root and as `dfr`. `ssm-user`, the
account of a Session Manager session, has it (`ssm-user ALL=(ALL) NOPASSWD:ALL`), and so has
`ec2-user`. A narrower rule is not enough: sudo then refuses the call itself, with
`sudo: sorry, you are not allowed to set the following environment variables: …`. In a terminal
sudo may ask for your password once. Without a terminal (SSM Run Command, cron, a script), the
rule needs `NOPASSWD`.

| Code | Meaning |
|---|---|
| `sudo_refused` | sudo would not run the command as `dfr` or as root for this account, or wanted a password with no terminal to ask in: the account needs full sudo with `SETENV` |

**Who runs what.** `dfr` runs each command through sudo with the service's files named, so every
command reads them as the replicator gets them from systemd. Most commands run as the service user
`dfr`, so `dfr status`, `dfr config` and `dfr check` see what the replicator sees. Those that write
root's files or drive systemd run as root. Help runs as you
([read-only and write commands](#read-only-and-write-commands)). No account can be limited to
reading: every account that runs dfr may run all of it.

**Who ran what.** The [activity log](#activity-log) names the OS account that ran each command.
Through Session Manager that is `ssm-user` for everyone. To tell people apart, choose one:

- One OS account per person, through Session Manager's Run As. Set the preference
  `runAsDefaultUser`, or the tag `SSMSessionRunAs` on each person's IAM user or role, to an account
  on the host. Give each such account sudo through a group, in a file `visudo` checks first:

  ```bash
  sudo groupadd dfr-operators
  sudo usermod -a -G dfr-operators <account>
  sudo visudo -f /etc/sudoers.d/dfr-operators
  ```

  In it, write the line `%dfr-operators ALL=(ALL) NOPASSWD:SETENV: ALL`. To keep a password
  instead, leave `NOPASSWD:` out and give each account one (`sudo passwd <account>`). A command
  without a terminal is then refused.
- Or keep `ssm-user` and read who it was in AWS. CloudTrail's `StartSession` and `SendCommand`
  events name the IAM principal, and Session Manager's session logging keeps what each session
  typed.

**The wrapper** is a file, `/usr/local/bin/dfr`, which `install.sh` installs. It works in any
shell, the `sh` a Session Manager session starts in included.

- `--set KEY=VALUE` holds for one command and says so on standard error. The commands that take
  it are in [configuration files](#configuration-files-configd); the lasting way is
  `dfr config set KEY=VALUE`.
- sudo drops your shell's `DFR_CONFIG` and `DFR__…` variables: put `DFR__` values in the
  environment file.
- `dfr --config NAME`, before the command, runs it with a rehearsal's file
  ([rehearsal](#rehearsal-before-the-cut-over)).
- Options are never abbreviated (`--a` is not `--apply`). One outside its mode is refused with
  exit 2, not ignored.

## Activity log

Every command run on the host leaves one record in `/var/log/dsql-fallback-replicator/activity.log`
when it ends. Its line gives the time in UTC, who ran it (the account behind `dfr`'s sudo, or
`systemd`), the command, its exit code, how long it took, the screen's first line (`said:`) and,
for a failure, the error. `dfr run` also writes a line when it starts. A rollback, a resync and the
teardown write one once they hold their lock (`→ started`). Secrets are masked, as in every
message.

```
2026-11-30T09:12:03Z  ssm-user  rollback  → exit 0 · 52.3s
2026-11-30T09:14:40Z  systemd  run  → exit 4 · 3d 2h
2026-12-18T03:05:40Z  ssm-user  start  → exit 0 · 4.1s · said: cancelled: nothing changed (got an empty line, not yes)
2026-12-18T03:06:14Z  ssm-user  start  → exit 0 · 30.9s · said: done: replication is on
    | done: replication is on
```

Every command but the views (`status`, with `--wait` and `--watch` too, `logs`, a shell,
`--version` and `help`) keeps its full rendering under its line, what `--verbose` prints, each line
after `    | `. The word typed at a question is kept too. With
`observability.activity_log_verbose: false` the log keeps the lines only (examples/config.yaml).
`dfr run`'s output (the journal has it), `config set-password`'s, a script `dfr setup` prints for
the admin shell and the row values of `verify --pk --show-values` and `admin dlq --raw` are never
kept.

`dfr logs --activity` shows them: a date line a day, then a row a command with the time, who ran it,
the command and how it ended: `done`, `differs` (a verify that found a difference), `not yet`,
`cancelled`, `refused`, `stopped`, `error`, `cannot tell`, `dry run`, a status word (`READY`),
`started`, `fetched` (the admin shell got its script: how it ran there is in
`~/dfr-setup/<form>.log`), or `exit N` for a shell, an older record, or a `done`, `nothing to do` or
`dry run` that exited other than 0 (a refused dry run). Without `-n`, `--since` and `--until` the
list starts at this fallback's `configure` (the one after a teardown) and holds at most the last 20.
`-n N` reaches further: the dim line `above: the fallback taken down <YYYY-MM-DD HH:MM> UTC` marks
where the earlier fallback's commands end. `--grep RE` matches who ran it, the command or how it
ended, never the kept output (`--grep '^teardown'` is the command teardown, not `setup teardown
--packed`). `--output` shows the last command (`-n N`: the last N) in full: its row, then the screen
it kept.

After a failure, a stop or cannot tell, the screen ends with a dim `details:` line that leads
here, such as `dfr logs --activity --grep verify -n 1 --output`: the record of that command.
Without `--grep`, `dfr logs --activity -n 1 --output` shows the newest record, so a command run
in between shows first: `-n 2 --output` reaches the one before it.

Every time dfr prints or reads is UTC, journalctl's in `dfr logs` too, whatever the host's
timezone. A relative time such as `-1h` works in the read filters only; a command that changes
something takes an exact time. Past 10 MiB the file moves to `activity.log.1`, so at most 20 MiB
is kept. `observability.activity_log: null` turns the log off.

## Crash files

A bug in dfr, an unexpected internal error, leaves its masked traceback in a file of its own, in
`/var/log/dsql-fallback-replicator/crash/`. The file is named by the minute in UTC and the command
(`20261209-0412-rollback.txt`). The error names it on a `trace:` line. A read-only command writes
its crash file too. The newest 20 are kept.

To report a bug:

1. [host] Find the file: the `trace:` line names it. Else list the newest first:

   ```bash
   sudo ls -lt /var/log/dsql-fallback-replicator/crash/
   ```

2. [host] Read it as root. The file is the service user's, so `cat` as yourself says
   Permission denied.

   ```bash
   sudo cat /var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt
   ```

3. Attach the file and what `dfr --version --verbose` prints to a GitHub issue. That report reads
   local files and programs only. Its `wrapper` and `unit` rows say whether those files changed
   since the install.

Where the file cannot be written, as on a workstation, the error says `trace: not written (…)`.
The masked report then follows the error on standard error: attach that instead.

## Debug lines

When an error says `out of reach`, these lines show which endpoint did not answer. `--debug`,
anywhere among a command's words, or `DFR_DEBUG=1` in the environment prints one line on standard
error per AWS and database call. The wrapper passes `DFR_DEBUG` on through sudo. Each line names
the call, the host, the address this host resolved it to, the attempt, AWS's status or error code
and how long it took. `private` is a VPC endpoint or the VPC itself; `public` is the internet,
through a NAT gateway.

```
debug: these lines name hosts and addresses: keep them out of public posts
debug: secretsmanager GetSecretValue · secretsmanager.ap-northeast-2.amazonaws.com 52.95.1.10 (public) · attempt 1 · 200 · 88 ms
debug: kinesis ListShards · kinesis.ap-northeast-2.amazonaws.com 10.0.12.34 (private) · attempt 2 · ThrottlingException · 41 ms
debug: connect postgresql · orders-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com:5432 10.0.3.21 (private) · attempt 1 · failed: timed out · 10.0 s
```

A line never holds a call's parameters, its body, SQL, a user name or a password. A failed
connect says one word, such as `timed out`, `refused`, `does not resolve`, `login refused` or
`TLS`. The activity log does not keep these lines.

For `dfr run`, the service:

1. [host] Open a drop-in for the unit. In the editor, write `[Service]` and, under it,
   `Environment=DFR_DEBUG=1`.

   ```bash
   sudo systemctl edit dsql-fallback-replicator
   ```

2. [host] `dfr stop`, then `dfr start`: the drop-in applies from the next start. `dfr start`
   alone says nothing changed, since a unit's drop-in is no configuration file.
3. [host] When done, remove the two lines the same way, then stop and start it again.

The replicator then logs only the calls that fail, each as a journal warning `call failed` with its
fields. `dfr logs --grep 'call failed'` finds them; `dfr logs --errors` leaves them out.

## Commands in progress

A rollback, a resync that may write and a teardown's host part are **in progress** from the moment
they may change the target to their end. Each holds a lock on its own connection to the target,
and a row that says who runs it, where, since when and at which phase. `dfr` and `dfr status` show
it under the verdict (`· in progress  dfr rollback by alice since 14:31 UTC, at its questions; …`).

| Starting | Refused while |
|---|---|
| `dfr rollback` in a terminal, `rollback --apply` | another rollback, a teardown |
| a resync that may write | a rollback, a teardown, another resync |
| `dfr teardown`, when it may change something | a rollback, another teardown |
| `dfr admin state reset` | a rollback, a teardown |
| `dfr admin state drop` | a rollback |

Reads, `dfr status`, `dfr` alone and the rollback dry run take no lock and are never refused. No
command waits behind another. A refusal exits 1, changes nothing, and names who holds the lock and
how to end it.

**Ending a holder left at its question.** A holder at its question has changed nothing. It keeps
its lock until its process ends, however long the question waits: a terminal left open, a lost
session.

1. Ask whoever started it, whom the row names, to answer or to press Ctrl-C in its terminal.
2. [host] If that is not possible, check that it is the one left there, on the host the row names:

   ```bash
   ps -o pid,etime,args -p 4242
   ```

3. [host] End it. Its lock ends with its connection, and its row reads as left over.

   ```bash
   sudo kill 4242
   ```

Never stop a holder past its question (`rolling back`, `stopping replication`,
`dropping _dfr_meta`): let it finish, and read what it left.

**Left over.** A row whose lock is gone is left over: its process ended without finishing, killed
or with its host lost. It blocks nothing, shows for a day, and says whether it changed anything.
The next command of that kind replaces it. Look at what it left: for a resync, `dfr status` names
its unfinished tables.

The locks need a session-mode connection. Behind a transaction-mode pooler (PgBouncer in
transaction mode, RDS Proxy with pinning off), a command that runs reads as left over. Connect the
host to the target directly, as the preparation does.

## SQL shells

`dfr shell target` opens psql, or the MariaDB or MySQL client on a MySQL target, on the target as
the replicator connects. It logs in with `target.admin_credentials` when set, else
`target.credentials`, with `target.tls`. `dfr shell dsql` opens psql on Aurora DSQL as
`source.database_role` with an IAM token, always verify-full. Arguments go to the client
(`dfr shell dsql -c 'SELECT 1'`), and so does a file on standard input
(`dfr shell target < file.sql`). On a MySQL target `-c` becomes mysql's `-e`, which it takes
once: give several statements in one `-c`. Ctrl-C cancels the running query, and the shell goes
on.

Without `--write` both shells are read-only. The client is opened with read-only session
settings, and psql always with `-X`, so no `~/.psqlrc` changes the session first. A read prints
nothing of dfr's own, only the client's output; DSQL's terminal session, which nothing guards,
prints one line first (the table).

| Shell | Opened with | Covers |
|---|---|---|
| `dfr shell target`, PostgreSQL | `PGOPTIONS` with `-c default_transaction_read_only=on` | every transaction of the session, in every input mode; the server refuses a write |
| `dfr shell target`, MySQL | `--init-command=SET SESSION TRANSACTION READ ONLY`; an `--init-command` of your own is refused | every transaction of the session, DDL included |
| `dfr shell dsql` | `-c`, `-f` and standard input run inside `BEGIN READ ONLY` … `ROLLBACK`; `-1` is refused, since it would commit | that input, as one transaction under DSQL's 5-minute limit. **In a terminal nothing guards it**: its line says `read-write on DSQL` first |

**The settings guard against mistakes; they are not a security boundary.** A deliberate
`SET default_transaction_read_only = off` or `SET SESSION TRANSACTION READ WRITE` can still write,
and so can a `COMMIT` in DSQL's wrapped input. A client escape such as `\!` acts on the host as
`dfr`. Give a shell only to the people who may operate the fallback.

To write on purpose, put `--write` right after `target` or `dsql`. It asks nothing: typed with it,
the write is your choice. Before the client starts, dfr prints one line on standard error that
says where the write goes and what a write there does, such as
`read-write on DSQL, the application's database: writes replicate` or
`read-write on the clone app-fallback: replication writes here too`, and nothing after the client's
output. It runs the same way without a terminal; `--yes` changes nothing. To create a table or
column (step 1 of [c](#c-adding-and-excluding-tables)), or to change data, open a session:

```bash
dfr shell target --write
```

or run one statement:

```bash
dfr shell target --write -c "ALTER TABLE app.orders ADD COLUMN note text"
```

```bash
dfr shell dsql --write -c "CREATE INDEX ASYNC orders_id ON app.orders (id)"
```

Until a rollback the target is the replicator's: a write to a replicated table is overwritten by
the next change from DSQL, or holds replication up. A write in DSQL is the application's data, and
replicates like it.

A shell left open past its IAM token, an hour on DSQL and 15 minutes with `iam_auth`, cannot
reconnect: open it again. SQL given with `-c` is on the command's activity log line, a password
literal masked; sudo's own log has the whole line.

## Exit codes

The `--help` of `status`, `check`, `verify`, `rollback` and `start` ends with its exit codes; for
`status` they are its verdict. This table holds every command's:

| Code | Meaning | systemd shows (`dfr run`) |
|---|---|---|
| 0 | success; a word not typed at the question (`cancelled: nothing changed (got an empty line, not yes)`) | - |
| 1 | runtime error, or a check says no; an admin shell script's need list (`N items need you`): the rest was done; for `dfr run`, a fatal error | `activating (auto-restart)`: restarted |
| 2 | configuration or usage error; the preview of a write that asks, without a terminal or `--yes` (never `verify`, which asks nothing); `--set` on a command that does not take it; for `dfr run`, a stop every start would meet again | `failed`, `status=2`: not restarted |
| 3 | `dfr run`: the restart stop, or a sentinel it cannot read. The others: cannot tell (`check: cannot tell: …`): the target, Kinesis or DSQL out of reach; `status` unavailable or a usage error | `failed`, `status=3`: not restarted |
| 4 | replication frozen by `rollback --apply` ([k](#k-rolling-back-to-aurora)) | `inactive (dead)`, `status=4`: not restarted |
| 129 | hung up (SIGHUP): the terminal went away, such as a closed Session Manager tab; `hung up (terminal gone)` when no SIGHUP came | - |
| 130 | interrupted (Ctrl-C): the screen says whether anything changed | - |
| 143 | terminated (SIGTERM, a `kill`): the screen says so | - |

Code 2 also covers `not yet: no clone until the cut over day` from a command that needs the target
before the clone ([why replication does not start](#why-replication-does-not-start)). The writes
that preview are the `write: shows, then asks` row of
[read-only and write commands](#read-only-and-write-commands); `verify` asks nothing and runs
without a terminal too.

Code 3 also means:

- cannot tell, in `check`, `run --check`, `run --dry-run`, `dfr` alone, and `dfr start` before the
  first start;
- in `init`, that only DSQL or AWS items failed after replication started;
- in `verify`, that a table could not be compared and none differed;
- in `teardown`, that the state store could not be read;
- sudo would not run it for this account (`sudo_refused`, [access and sudo](#access-and-sudo)),
  in `dfr` alone, `status` and `check`; the other commands exit 2 for it;
- a bug in dfr where 1 is an answer, in `verify`, `rollback --dry-run`, `status` and `dfr` alone
  ([crash files](#crash-files)); the other commands exit 1 for a bug.

**Not counted toward the restart stop.** After `policy.crash_loop_limit` fatal exits of the
replicator in a row, it writes the sentinel ([i](#i-restart-stop-after-repeated-crashes-sentinel)).
These exits are not counted:

- the target, Kinesis or the AWS API out of reach or limiting the calls, in the replicator's start
  checks too. That covers an endpoint, a VPC endpoint and the instance credentials. systemd restarts
  the replicator until they answer.
- another instance holding the lease ([d](#d-replication-is-not-running-process_down)).
- a stop every start would meet again (exit 2), each in
  [why replication does not start](#why-replication-does-not-start). systemd does not restart it:
  fix the cause, then `dfr start`.

What `--help` does not say:

- `config set` exits 1, and changes nothing, when a later layer would override a value it writes.
- `dfr shell target` and `dfr shell dsql` exit with the client's code, or 2 when they refused
  before the client started.
- The replicator's errors carry journal priority 3: `dfr logs --errors` lists only them.
- The replicator's heartbeat, `alive` once a minute, is one line in `dfr logs`: the verdict and the
  canary's lag first, `…` for the fields that do not fit. `dfr logs -o cat` shows every field.
- `--verbose` shows AWS's whole answer to an AWS error (`detail:`); `--json` keeps it in
  `error.detail` ([JSON documents](#json-documents)).

A mistyped command (exit 2) gets the closest command under `next:`. Nothing ever runs in its
place, and `--verbose` adds the other close words:

```
$ dfr stat
error: unknown command stat

next: [host] did you mean:
    dfr status
```

When a signal may have left a change half made, run `dfr`: it says where things stand. After a
lost session, its activity line and `sudo journalctl -t dfr` name the signal (`terminal gone` when
none came). A second SIGTERM ends a stopping command at once.

### How to read a screen

- Line 1 is the state: a lead such as `done:`, `differs:` (`verify` found a difference), `not yet:`,
  `refused:`, `cancelled:`, `stopped at …`, `cannot tell:` or `dry run:` with a short reason, or for
  `status` its verdict word (`READY  replication is current; every table matches DSQL`).
- Under it, only what blocks now or needs a look: `✗` blocks, `!` needs a look (change it, or accept
  it on purpose). A run that stopped has `done` and `to do` rows; a finished one may have `left`
  rows, what is now yours. `--verbose` adds the passed checks (`✓`), the notes (`·`), the facts and
  the codes, and `--json` has everything.
- `next:` says the one thing to do now, after one blank line, with its command on a line of its
  own at an indent of 4, so that a triple-click copies a line that runs. Its tag says where to run
  it: `[host]` (the replicator host) or `[admin shell]` (the shell with admin credentials). A value
  to copy that is no command (a writer endpoint) has no tag. A screen with nothing left to do has
  no `next:` (`done: 7 tables match DSQL`).
- A block of 2 or more lines to copy stands between `-- copy from here: <n> lines` and `-- to here`:
  copy the lines between them. A command that reads the terminal (a question, a pager, a SQL
  session, `status --watch`) is the last line of its block.
- After a failure, a stop or cannot tell, a dim last line `details:` says where the rest is: on the
  host the command's record (`dfr logs --activity -n 1 --output`, [activity log](#activity-log)),
  in the admin shell its log (`~/dfr-setup/teardown.log`).
- A command that cannot be undone shows what it changes first and, in a terminal, asks for a word
  ([read-only and write commands](#read-only-and-write-commands)).
- While it runs, one line on standard error says what it does and for how long, and is erased
  before the screen goes on: `◌ creating the CDC stream (2 of 5 done), 41s · safe to Ctrl-C`. A run
  of several steps after its question counts them, a run again the whole job, and its time is the
  run's since the answer, not the step's. An end whose subject is a set of AWS resources counts
  them too (`done: 5 AWS resources are created`, `done: the fallback is taken down (7 deleted)`).
  `· safe to Ctrl-C`: a Ctrl-C now leaves nothing half done. In a terminal the line's time is cyan
  and a whole `!` row is yellow; `✓`, `✗` and `·` color only their mark.
- `dfr help` with a code (`dfr help verify_mismatch`) or a title (`dfr help Verification`) shows
  that part of this runbook or the guides on the host. `NO_COLOR`, `--no-color` or `TERM=dumb` turn
  the colors off.

## JSON documents

`--json` is listed in the help of every command that takes it. It writes one JSON document on
standard output and nothing else there; the text of an error goes to standard error, as without
it. A script reads the document's keys, never the screen's words.

- **The header.** A report and an error document carry `schema_version`, `generated_at` (UTC,
  ISO 8601), `replicator_version`, `replicator_build`, `command`, `config` and `exit_code`.
  `replicator_build` is the build's commit, and `config` the configuration's file; each is null
  when not known. The reports are `dfr` alone, `check`, `init`, `verify`, `rollback`,
  `run --check`, `run --dry-run`, `admin resync`, `dfr config` and a preview before the word is
  typed. A report adds `ok`, `verdict`, `items`, `facts`, `next` and the command's own `data`.
- **`dfr status --json`** has a document of its own: the header without `command`, then `verdict`,
  `headline`, `reasons` and the state it read. Each reason's `code` is one of the
  [status reasons](#status-reasons).
- **`schema_version`** goes up when a key is removed or renamed or its meaning changes. A key added
  leaves it as it is, so a reader ignores the keys it does not know. An optional key is absent,
  never null: `error.detail`, `error.code`, `then`, `in_progress`, and status's
  `verify.round_eta_seconds` and `resync.eta_seconds` ([time left](#reading-status)).
- **The error document.** A command that ends in an error writes the header, `"ok": false` and
  `error`. `error` holds `what`, `why`, `note`, `commands` and `kind` (`config`, `unavailable`,
  `refused`, `runtime` or `internal`), and two optional keys. `detail` is AWS's whole answer, or a
  bug's `trace: <path>` first. `code` is the error's stable word when a table of this runbook
  explains it: `kinesis_unreachable`, `kinesis_missing` or `no_clone`
  ([why replication does not start](#why-replication-does-not-start),
  [status reasons](#status-reasons)). A script tells errors apart by `error.code` and `exit_code`.
- **`dfr status --watch --json`** writes one document a refresh, each on one line (NDJSON), until
  Ctrl-C.
- **Commands for a script.** Each command in `next.commands` and `error.commands` has `text` and
  `where` (`host` or `admin shell`). Where a script must not be asked, it is the form with `--yes`,
  marked `"confirmed": true`; the screen shows the form that asks.
- **Documents of their own.** The listings hold the command's own keys, with
  `"schema_version": 1` and no other header key: `admin checkpoint`, `admin dlq`,
  `admin transactions` (which names it `version`) and `dfr status --tables`. So do the results of
  `admin checkpoint replay` and `admin dlq replay`; their previews are reports.
- **No document.** start, stop, teardown, logs, shell, configure, setup, config set, config
  set-password, admin mapping export, admin dlq purge, admin state unfreeze, admin state reset,
  admin state drop and admin transactions ack take no `--json`: each prints its own steps or
  hands the terminal to another program, and its exit code is the one to read
  ([exit codes](#exit-codes)).

---

## Downtime tolerance and Kinesis retention

The Kinesis retention is how long the target or the replicator can be down without losing
changes. Choose it from the longest outage you must survive, for example a long weekend plus the
time to notice. Raise it in the admin shell; the host's role cannot change the stream:

```bash
aws kinesis increase-stream-retention-period --stream-arn <arn> --retention-period-hours 336
```

The maximum is 8760h. Retention beyond 24 hours is charged as extended retention, and beyond 7
days as long-term retention; see
[Kinesis Data Streams pricing](https://aws.amazon.com/kinesis/data-streams/pricing/).

Watch what is left with `dfr status --verbose`'s `Safety margin` ([e](#e-long-target-outage)), or
with the `RetentionHeadroomHours` metric that the replicator publishes ([a](#a-infrastructure), step 5).

---

## Security: IAM, database accounts and TLS

- The replicator authenticates to AWS with the host's instance profile only. The configuration
  holds no access keys.
- The host's role reads, connects and reports. The admin shell makes and deletes every AWS
  resource, under a policy dfr prints and never applies.
- The replicator opens no listening port.
- Secrets never appear in logs, errors or `status`.
- Every database connection is encrypted, and by default verifies the server's certificate and
  host name (`verify-full`).

### IAM least privilege

The host's role gets two inline policies, filled in from the configuration (`<h8>`:
[a](#a-infrastructure), step 3). DSQL writes into the stream with a role of its own.

| Policy | Action | Resource | Why |
|---|---|---|---|
| base: `dsql-fallback-replicator-<h8>`, by the preparation script | `kinesis:DescribeStreamSummary`, `kinesis:ListShards`, `kinesis:ListStreamConsumers`, `kinesis:GetShardIterator`, `kinesis:GetRecords` | the Kinesis stream | read CDC records |
| | `kms:Decrypt`, only through Kinesis | the stream's customer managed key | only with such a key; the preparation writes it, and replaces one added by hand |
| | `dsql:GetStream`, `dsql:ListStreams` | the cluster and its streams | CDC stream status; init finds the stream |
| | `dsql:DbConnect`, or `dsql:DbConnectAdmin` when `source.database_role` is `admin` | the cluster | catalog, canary, verify, resync |
| | `cloudwatch:PutMetricData` | `*`, limited to the namespace | metrics |
| | `sns:Publish` | the topic | only when `observability.sns_topic_arn` is set |
| target: `dsql-fallback-replicator-target-<h8>`, by the clone or the access script | `secretsmanager:GetSecretValue` | the configured secrets | target credentials, `admin_credentials` included: a rollback needs it in an emergency |
| | `kms:Decrypt`, only through Secrets Manager and for that secret | a secret's customer managed key | with `target.existing` only |
| | `rds-db:connect` | `dbuser:<resource-id>/<user>` | only with IAM database authentication |
| CDC role `dfr-dsql-cdc-<h8>`, its policy `dfr-dsql-cdc-kinesis-<h8>` | `kinesis:PutRecord`, `kinesis:PutRecords` | the stream | DSQL writes the CDC records; the role trusts only this cluster's streams, in this account |
| | `kms:GenerateDataKey`, only through Kinesis | this account's keys, for this stream | encrypt the records |

### The admin shell's policy

`dfr setup admin-policy` on the host prints the IAM policy the admin shell's credentials need
for this deployment
([getting started, The admin shell's IAM actions](getting-started.md#the-admin-shells-iam-actions)
lists its actions). It is printed, never applied, and makes no AWS call. Hand it to your IAM
team to attach to the admin shell's role:

```bash
dfr setup admin-policy > dfr-admin-policy.json
```

Every name in it is this deployment's, from the configuration. The deletes name only what dfr
made: the original is read and restored from, never changed. No statement names a network range.
A `*` stands only where the configuration has no name:

| Where the policy has `*` | Why |
|---|---|
| the Sid `Read`: `ec2:DescribeSecurityGroups`, `ec2:DescribeNetworkInterfaces`, `ssm:DescribeInstanceInformation`, `ssm:GetCommandInvocation` | IAM scopes these actions to no resource |
| a CDC stream under the cluster, the clone's managed secret (`rds!*`), the final snapshot after the clone's name | AWS names each when it makes it |
| the original's writer instance, and its parameter, subnet and option groups | the configuration does not name them: they are read, or come with the restore |
| KMS keys, for `kms:DescribeKey` | read only: the stream's and the secrets' keys |
| KMS keys, for `kms:CreateGrant` in `CutOverDayKmsGrant` | only through RDS and for an AWS resource: RDS asks the caller for a grant when it restores with the original's customer managed key |
| a role passed with `iam:PassRole` | the original's Enhanced Monitoring role, passed to `monitoring.rds.amazonaws.com` only |
| the clone's security group, and the VPC it is made in | the group is matched by its `Name` tag, `dfr-fallback-db-<clone>` |

A policy over 6,144 characters, as an Aurora MySQL deployment's usually is, does not fit a managed
policy: attach it inline, or each `--step` document as a managed policy of its own.

**The access script** (`target.existing`) has the step `Access` in place of `CutOverDay`, and
`dfr setup admin-policy --step access` prints it alone. The rule it adds with `INGRESS_GROUP=` is
scoped by `ec2:Vpc` to the database's VPC. The policy writes that VPC as `<the database's VPC>`,
for your IAM team to fill in. Grant no RDS write on the database (`rds:Modify*`, `rds:Reboot*`,
`rds:Delete*`): the access script needs none.

Try the policy in a [rehearsal](#rehearsal-before-the-cut-over) before the cut over day.

### Database accounts

dfr connects as a DSQL role and one or two target accounts. The default needs nothing created.
Dedicated accounts give least privilege. `dfr setup sql` on the host prints their statements for
your engine, with the `AWS IAM GRANT` that maps the DSQL role to the instance role.

**The default** (`dfr configure`) is the DSQL `admin` role and the target's admin user, from its
Secrets Manager secret. init creates the canary schema and table as `admin`. The cost is
privilege: the long-running process can change the schema.

- If the original has no RDS-managed secret, put the admin user's name and password in a Secrets
  Manager secret of your own. Its JSON is `{"username": "...", "password": "..."}`. Or use
  `password_env` ([below](#passwords-in-an-environment-file-password_env)).
- On the cut over day, `dfr setup clone` puts the clone's own RDS-managed secret in place of the
  original's ([b](#b-start-order-around-the-cut-over), step 4). A secret of your own stays.
- A target that keeps the original's RDS-managed secret works only for a few days. RDS rotates it
  every 7 days by default and changes only the original's password: then the replicator can no
  longer connect.

**Where each password comes from.** `target.credentials` (the replicator's account) and
`target.admin_credentials` each take exactly one of:

| Option | The password | After a password change |
|---|---|---|
| `secret_arn` (recommended) | in Secrets Manager; nothing on the host | nothing: after an authentication failure the replicator reads the secret again |
| `iam_auth: true` and `username` | none: a token from the instance role (`rds-db:connect`); not verified on Aurora MySQL, so use a secret there | nothing to change |
| `password_env` and `username` | the simplest without Secrets Manager: in a root:dfr 0640 file on the host | the three steps [below](#passwords-in-an-environment-file-password_env) |

dfr never turns IAM database authentication on: the database's owner does, and on PostgreSQL
grants `rds_iam` to the user (`dfr setup sql` prints the grant).

**Dedicated accounts**, for least privilege: two target accounts keep the long-running process at
DML, and a DSQL role of its own limits what it reads.

| Account | Setting | Needs | Used by |
|---|---|---|---|
| replicator's account | `target.credentials` | SELECT, INSERT, UPDATE, DELETE on the replicated tables and `_dfr_meta`; on Aurora PostgreSQL 15 or later also `SET ON PARAMETER session_replication_role` | the replicator and the other commands |
| admin account | `target.admin_credentials` | create and migrate `_dfr_meta`; at a rollback, advance sequences or AUTO_INCREMENT and, on Aurora MySQL, create the triggers again | `init`, `rollback --apply`, `admin state`, `admin dlq purge` |
| DSQL role | `source.database_role`, other than `admin` | SELECT on the replicated tables, USAGE and CREATE on the canary schema, and an `AWS IAM GRANT` to the instance role | the commands that read DSQL |

The DSQL role sees, and replicates, only the tables it can read. Without `target.admin_credentials`
the replicator's account does both jobs, as the admin user does by default. On a clone, Aurora MySQL
has no SUPER, so a trigger that `rollback --apply` creates again gets the admin account as its
DEFINER. Grant that account what the trigger bodies read and write.

**Switching to dedicated accounts.** On a database others use (`target.existing`) they are the
better default: init warns when the replicator's account is the master user.

1. [host] Print the statements for the database's owner:

   ```bash
   dfr setup sql
   ```

2. The database's owner runs them: dfr runs none of them.
3. Make a Secrets Manager secret per account, its JSON `{"username": "...", "password": "..."}`.
4. [host] Point dfr at them:

   ```bash
   dfr config set target.credentials.secret_arn=<arn> target.admin_credentials.secret_arn=<arn>
   ```

5. [admin shell] With `target.existing`, run the access script again
   (`cd ~/dfr-setup && ./dfr-run access`): it puts the new secrets in the host's target policy.

#### Passwords in an environment file (`password_env`)

`password_env` names a variable in `/etc/dsql-fallback-replicator/env`, never the password:

```yaml
target:
  credentials:
    username: dfr_run
    password_env: DFR_TARGET_PASSWORD
  admin_credentials:
    username: dfr_admin
    password_env: DFR_ADMIN_PASSWORD
```

The file is root:dfr 0640, like `config.yaml`: only root and the service user can read it, and
the commands refuse it otherwise. Put no AWS keys in it: the instance role gives the replicator
its AWS credentials.

**To write a password**, run this on the host, in a terminal:

```bash
dfr config set-password DFR_TARGET_PASSWORD
```

**To change a password**, keep this order, because the replicator reads the file only when it
starts:

1. [host] Write the new one into the file: `dfr config set-password NAME`.
2. Change it in the database, where no history or log keeps it: `\password dfr_run` in psql, or
   `ALTER USER 'dfr_run'@'%' IDENTIFIED BY '...'` in the mysql client.
3. [host] Apply it right away: `dfr start`. Until then a new connection of the replicator fails
   and stops it.

**Without the tool**, before it is installed for example, create the file empty with its owner
and mode first. A file created by `sudoedit` would usually be readable by every user on the host.
Then write it with `sudoedit`, so that the passwords reach no command line, `ps` or shell history:

```bash
sudo install -m 0640 -o root -g dfr /dev/null /etc/dsql-fallback-replicator/env
sudoedit /etc/dsql-fallback-replicator/env
```

Write one `NAME='value'` line per variable, such as `DFR_TARGET_PASSWORD='...'`, with no
`export`. A password that holds a `'` goes in double quotes, with a `\` before each `"`, `\`,
`` ` `` and `$`. Comments go on lines of their own. With vim, `SUDO_EDITOR='vim -n -i NONE'` in
front of `sudoedit` keeps the passwords out of a swap file and `~/.viminfo`. Then run
`dfr status`, or `dfr check` before the first run: it names a bad line before the service does.

**What stays exposed.** The passwords are in the environment of the replicator and its verification
process, which root and `dfr` can read (`/proc/<pid>/environ`). If one of them crashes with a
core dump, systemd-coredump may write that environment into the journal. Secrets Manager avoids
both. The replicator never uses the admin account. To keep its password out of the service, add a
drop-in with `sudo systemctl edit dsql-fallback-replicator` that holds `[Service]` and
`UnsetEnvironment=DFR_ADMIN_PASSWORD`. The commands still read it from the file.

### TLS

By default both connections verify the server's certificate and host name (`verify-full`):

| Connection | Verified against | To change it |
|---|---|---|
| the target | the Amazon RDS global CA bundle shipped with the replicator | `target.tls_ca_file`, for another partition or a newer bundle |
| DSQL | the Amazon Trust Services roots shipped with the replicator | `source.tls_ca_file` |

`target.tls: require` encrypts without verifying: a host on the network path could pose as the
target and receive the password. `disable` is accepted only for a loopback host, for local tests.

---

## Known limitations

What dfr cannot do. The first list decides whether it fits; the rest is what to plan for.

### Before you adopt it

**Losing changes**

- It is not a backup: a wrong DELETE in DSQL reaches the target too. Restoring DSQL makes a new
  cluster, which needs a new fallback.
- Changes within the replication lag can be lost (the RPO). `Lag` in `dfr status` is measured with
  a canary row on one shard: a slower shard, or a change held back ([holds](#holds)) or set
  aside (a dead letter, below), can add to it.
- If replication or the target stays down longer than the Kinesis retention (168h unless you change
  it), the changes that expire are lost. The clone is then no longer a way back until you reload it
  ([g](#g-kinesis-retention-exceeded)).
- DSQL keeps changes it cannot write to Kinesis (role, KMS key, capacity) for one week at most,
  whatever the Kinesis retention. A CDC stream that lags too long becomes FAILED for good: create a
  new one and reload every table ([f](#f-cdc-stream-failed)).
- A change that cannot be applied, such as a value too long for the target column or one that breaks
  a CHECK or NOT NULL DSQL lacks, is set aside as a dead letter and does not reach the target
  ([h](#h-dead-letters)). Replication stops itself once 10 are pending, or, with 1,000 or more
  records in the last hour, more than 0.1% of them (`policy.dlq_threshold`).
- dfr sets up no monitoring outside the replicator: nothing tells you when the replicator or the
  host stops suddenly (a killed process, a lost host). Check `dfr status` regularly, or watch the
  systemd unit `dsql-fallback-replicator` or the EC2 status checks with your own monitoring. The
  replicator's SNS notices, if you set a topic, come only while it can still send them.

**The data in the target**

- Each replicated table needs a primary key, and a conversion for each column. `init` names the
  tables that cannot be replicated: change or exclude them, best found in a
  [rehearsal](#rehearsal-before-the-cut-over). A key that became a UUID in the migration
  (`CONVERT_TO_UUID`) needs the same change on the target.
- On a MySQL target, text keys that its collation treats as equal become one row, and the last
  change applied wins. MySQL 8's default `utf8mb4_0900_ai_ci` ignores case and accents: if DSQL can
  hold such keys, give the key column `utf8mb4_0900_bin`.
- DDL is not replicated: make each schema change on the target too. A table or column created in
  DSQL after the cut over also needs its earlier rows copied
  ([c](#c-adding-and-excluding-tables)).
- The target is not transactionally consistent: rows converge by last-writer-wins per key, and
  foreign keys are not enforced meanwhile. An application that reads it must allow for transactions
  applied in part and for orphans.
- Columns the migration left out keep their values in existing rows, and get NULL or their default
  in new ones. One with ON UPDATE CURRENT_TIMESTAMP gets the replication time. `init`
  refuses a table whose left-out column is NOT NULL without a default.
- Verification does not compare a column whose DSQL text the target parses into another type (an
  array, `inet` or `xml` on PostgreSQL), or one that `mapping.column_expressions` writes. A table
  can match while such a column differs: the record of `dfr verify` lists it under `not compared`.
- After a DSQL failure nothing can be verified. Each table keeps its last match, and
  `dfr rollback --dry-run --verbose` counts the rows changed since.

**Where it runs**

- One host in the DSQL cluster's Region, with no standby: you replace a lost host by hand
  ([replacing the host](#replacing-the-host)). The CDC stream and the Kinesis stream are in that
  Region too, so the fallback does not cover its loss.
- RDS targets and `target.existing` are not yet validated end to end on AWS, only Aurora clones
  are: test them fully first.
- The target is reached at the database's own writer endpoint: no RDS Proxy (dfr does not detect
  every one), no reader or custom endpoint, and no AWS Advanced Python Wrapper. With
  `target.existing` it is in the same Region and account; one elsewhere, or behind a CNAME, is
  [a continuous replica](#using-it-as-a-continuous-replica).
- At most 5 replicators per DSQL cluster, since DSQL allows 5 CDC streams and each replicator has
  one. Give them all the same `source.canary_schema`. Each writes into one PostgreSQL database.
- After a target failover, replication resumes once the endpoint answers, plus up to about 90
  seconds of reconnect backoff. The clone has one instance: until you add a reader, its recovery
  can take about 10 minutes. Kinesis keeps the records meanwhile.

**Starting and going back**

- Stop the migration's forward CDC before replication starts: dfr cannot detect that it still runs,
  and relies on your answer (in a script, `--confirm-migration-complete`). If it reads the database
  dfr writes to, the two form a loop. With a clone there is no loop, but a late change can still
  overwrite the application's writes in DSQL.
- A rollback may leave a transaction in flight applied in part.
  `dfr admin transactions --status open --status incomplete` lists those it knows of; a CDC stream
  created before October 1, 2026 sends no transaction data, so the list stays empty.
- On PostgreSQL, a rollback advances only the sequences a replicated column owns (`serial`,
  identity or `OWNED BY`), and no descending one. Advance any other by hand before the application
  writes, or its new keys can collide.
- After a rollback, returning to DSQL needs a new migration of the target's data into DSQL, which
  dfr does not do, then a full reload ([returning to DSQL](#returning-to-dsql-after-a-rollback)).

### Values that do not arrive exactly

`init` warns about most of these, but shows only the first warning of the first five tables: after
it, `dfr status --tables --verbose` lists them all. Nothing warns about `bpchar`, NaN in a `numeric`
column, or zero dates. Each dead letter counts toward `policy.dlq_threshold`.

| Value | What arrives | What decides |
|---|---|---|
| `interval` | an approximation: a month is 30.4375 days, and '2 years' becomes '730 days 12:00:00' on PostgreSQL | nothing |
| `timetz` | the time in UTC; the original offset is lost | nothing |
| NaN, Infinity, ±infinity dates and timestamps, and dates outside the column's range (`TIMESTAMP` ends in 2038), on a MySQL target | nothing by default (a dead letter); `null` writes NULL into a nullable column, `clamp` the nearest value (NaN still fails) | `policy.lossy`, but never for a key column, or a year outside 1 to 9999 (a dead letter on either engine) |
| `numeric` that does not fit the column, on a MySQL target: DSQL allows 1000 digits, MySQL `DECIMAL` 65, 30 of them decimals | nothing by default (a dead letter); `null` and `clamp` as above | `policy.lossy` |
| MySQL `DATETIME`, `TIMESTAMP` or `TIME` without (n) | whole seconds, rounded, while DSQL `now()` fills 6 digits | `policy.fractional_seconds`: `dfr configure` sets `round`; with `fail`, the default otherwise, a dead letter, also with `policy.lossy: null` (`clamp` rounds). Declare key columns with (6): a key never rounds |
| NULL for a NOT NULL MySQL `DATE`, `DATETIME` or `TIMESTAMP`: a zero date became NULL in the migration | nothing by default (a dead letter); `zero-date` writes 0000-00-00, `default` the column's default | `policy.zero_date` |
| `bpchar` | no trailing spaces | nothing: `char(n)` columns compare equal on either engine |
| an `inet`, `cidr`, `macaddr` or `macaddr8` column in DSQL | nothing: the table is infeasible | make the DSQL column `text`, or exclude the table |
| a MySQL `FLOAT` primary key column | nothing: the table is infeasible | make the column `DOUBLE` |
| a schema, table or column name with `%` | nothing: the table is infeasible | rename it, or exclude the table |

For `interval` and `timetz`, a row copied before the cut over keeps its exact value until the row
changes in DSQL (any column) or the table is reloaded. Verify does not report the difference.

### What it costs to run

- Continuous verification reads every replicated table in full from DSQL and looks up every target
  key there, again an hour after each round ends. DSQL bills it as Read DPU (at least 2,000 per GiB
  and round, plus the key lookups) and Compute DPU: for a large database, raise
  `verify.interval_seconds`. The CDC stream (Stream DPU), the Kinesis stream and the EC2 host
  cost extra.
- One small watermark row is written per row write: about twice the row writes on the target. The
  watermark table holds one row per key changed in the last retention + 8 days, and after a full
  resync one per replicated row ([reloading tables](#reloading-tables-admin-resync)).
- One replicator writes to a target, and its host limits the rate
  ([measurements](../bench/README.md)). An application that writes faster for long builds up lag.
- If a MySQL target's binlog is on, it logs every replicated change too. The Aurora clone has it
  off. On RDS for MySQL leave it on: automated backups need it.
- On MySQL, init saves and drops the triggers of the replicated tables, and a rollback creates them
  again. On a clone their DEFINER becomes the rollback account, and a clone you keep without a
  rollback stays without them.
