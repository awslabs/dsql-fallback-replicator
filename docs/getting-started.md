# Getting started with dsql-fallback-replicator

A step-by-step guide for first-time operators. Follow the steps in order.

> [!IMPORTANT]
> This is an open-source project, not an AWS service, and it is not supported through AWS Support.
> It is provided as is under the Apache License 2.0. Before you use it in a production migration,
> review and test it in your own environment, including a rollback dry run
> (`dfr rollback --dry-run`), and work with your security and legal teams to meet your
> organization's security, regulatory and compliance requirements.

- Every command and the tables to look up: [Reference](#reference), at the end. The full reference
  is [runbook.md](runbook.md); Korean version: [getting-started.ko.md](getting-started.ko.md).
- Before production, go through this guide once in a development environment, the rollback (Part E)
  included.

---

## Part A. Before you begin

### What it does

After an application is cut over from Aurora to Aurora DSQL, the replicator copies DSQL's changes
back to Aurora. If DSQL fails, the application can go back to Aurora with its data.

```
application ──writes──▶ Aurora DSQL ──CDC stream──▶ Kinesis (dedicated)
                                                              │
                                                              ▼
            clone of the original Aurora ◀──applies── replicator (EC2)
```

It writes to a **copy-on-write clone** taken at the cut over. The Aurora you cut over from ("the
original") stays as it was: a second way back. The replicator is one process on the host, which
systemd runs. Every `dfr` command runs there, and `dfr` alone says what to do next. One host runs
one replicator: for more DSQL clusters or targets, set up one host each
([runbook, More than one replicator](runbook.md#more-than-one-replicator)).

### Three things to know

1. **Order matters.** Create the CDC stream days before the cut over (step 3): it captures only
   changes committed after it is `ACTIVE`. Stop the migration's own replication into DSQL (its
   "forward CDC") in step 4, before `dfr start`. Never stop the DSQL CDC stream.
2. **The Kinesis retention (168 hours by default) is your downtime budget:** a longer stop of the
   replicator or the target loses the changes that expire. If a stop may last longer, raise the
   retention
   ([runbook, Downtime tolerance and Kinesis retention](runbook.md#downtime-tolerance-and-kinesis-retention)).
3. **A rollback can lose what the replication lag holds** (the RPO): stop the application's
   writes to DSQL and let the lag drop first.

### Prerequisites

| Item | Requirement |
|---|---|
| Original Aurora | Aurora PostgreSQL 15+ or Aurora MySQL 3.x+ (or RDS for PostgreSQL 15+ / MySQL 8.0.23+); a primary key on every replicated table; on PostgreSQL, all of them in one database |
| Aurora DSQL | admin access; fewer than 5 CDC streams on the cluster; the same account and Region as everything else here (only the target of a [continuous replica](runbook.md#using-it-as-a-continuous-replica) may be elsewhere) |
| Replicator host | EC2, Amazon Linux 2023, 2 vCPUs or more (c7g.large), with an instance role and no access keys; a **Session Manager managed node** in a VPC that reaches the target; outbound HTTPS to Kinesis, Secrets Manager, CloudWatch, Systems Manager and the DSQL API, port 5432 to the DSQL endpoint, and HTTPS to github.com and PyPI (or your mirror) |
| Admin shell | AWS CloudShell or your workstation, with an AWS CLI v2 where `aws dsql create-stream help` works, `base64 --decode` and `gunzip` (Windows: WSL or CloudShell), and the IAM policy below. Long commands: [Idle sessions](#idle-sessions) |

The admin shell's credentials need an IAM policy. After step 2, `dfr setup admin-policy` on the
host prints it for this deployment, without applying it: have your IAM team attach it before
step 3. Its actions: [The admin shell's IAM actions](#the-admin-shells-iam-actions).

### Where each command runs

| Mark | Machine | Shell |
|---|---|---|
| **[admin shell]** | AWS CloudShell or your workstation, with admin AWS credentials | bash in CloudShell; often zsh on a Mac |
| **[host]** | the replicator host (EC2), over Session Manager (or SSH) | bash. Session Manager starts `sh`: type `bash` first |

The screens use the same marks. To read a section of this guide on the host, type
`dfr help 'Create the clone'`. A runbook letter or code works too: `dfr help m`, `dfr help no_clone`.
Another PC, person or Region gets the tools first: [A new admin shell](#a-new-admin-shell).

### Your values

`dfr configure` (step 2) asks for these; every later command is printed with them filled in.

| Value | Where it comes from |
|---|---|
| DSQL cluster id | the DSQL console, or `aws dsql list-clusters` |
| original cluster's writer endpoint | the RDS console (Connectivity), or `aws rds describe-db-clusters --query "DBClusters[].Endpoint"` |
| admin user secret | the original's **Master credentials ARN** (RDS console, Configuration); no such secret: [Database accounts](runbook.md#database-accounts) |
| schemas to replicate | each DSQL schema (on MySQL, database) whose tables the target has |
| SNS topic (optional) | a topic of yours for notices; empty: nobody is told |

---

## Part B. Preparation (days before the cut over)

### Step 1. Install on the host [host]

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

Then install. For a MySQL target, add `--with-mysql-client` (the MariaDB client the SQL shells use).

```bash
sudo sh ~/dfr/deploy/install.sh
```

**You see:**

```
done: installed 0.1.0, commit 7f3e2a1

next: [host] write the configuration:
    dfr configure
```

**If it fails:** do what its `next:` says; it gives the line that runs it again. When `git clone`
cannot connect, give the host outbound HTTPS to github.com and PyPI (or a mirror), or install from
a bundle built elsewhere.
Details, and how to pin a release: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### Step 2. Write the configuration [host]

```bash
dfr configure
```

With `target.existing`, answer 2 at `Where does the replicator write?`
([A database that exists now](#a-database-that-exists-now-targetexisting)): no clone is made, and
step 3b follows step 3.

**You see:**

```
$ dfr configure
a new configuration: Enter takes the answer in [brackets]
Target engine (aurora-mysql or aurora-postgresql): aurora-mysql
AWS Region [us-east-1]:
AWS account id [111122223333]:
Aurora DSQL cluster id: exampleclusterid0123456789
Kinesis stream for the CDC records [dfr-cdc]:
Where does the replicator write?
  1) a clone of the original Aurora cluster, made on the cut over day
  2) a database that exists now, used as it is (no clone)
Type 1 or 2 [1]:
Writer endpoint of the original Aurora cluster: app.cluster-c1a2b3c4d5e6.us-
east-1.rds.amazonaws.com
Name for the clone [app-fallback]:
Where should the replicator read the target's password?
  1) the admin user's Secrets Manager secret: its ARN comes next
  2) the env file /etc/dsql-fallback-replicator/env
Type 1 or 2 [1]:
ARN of the original cluster's admin user secret: arn:aws:secretsmanager:us-e
ast-1:111122223333:secret:rds!cluster-0a1b2c3d-AbC123
DSQL schemas to replicate, comma-separated (empty: all): app
SNS topic ARN for alerts (empty: no alerts):

done: the configuration is written, for a clone made on the cut over day

next: [admin shell] create the AWS resources:
  -- copy from here: 31 lines ----------------------------------------------
    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh
    …
  -- to here ---------------------------------------------------------------
```

The tool puts each block of two or more lines to copy between `-- copy from here: <n> lines` and
`-- to here`: copy the lines between the two markers. A command that asks is always the last line of
its block: paste the block, then answer. In a terminal the commands are bold, and `next:`, the
machine tags and the marks are in color: a whole `!` row is yellow, and the time on the line that
shows the running step is cyan.

To change a value later, use `dfr config set KEY=VALUE`, not an editor.

**If it fails:** its `next:` says what to do: do that.
Details: [runbook, Configuration files (config.d)](runbook.md#configuration-files-configd).

### Step 3. Create the AWS resources [admin shell]

Paste the block that `dfr configure` printed at its end: it has the host's instance id and Region
filled in. `dfr setup` on the host prints it again. Do not paste this guide's copy: it may be newer
than the host.

The admin shell runs, with its admin permissions, scripts that the replicator host generates:
whoever controls root on the host controls what those scripts do. To read a script before it runs,
get it without running it, read it, then run that copy: `cd ~/dfr-setup && ./dfr-fetch clone`, read
`~/dfr-setup/dfr-clone.sh`, then `cd ~/dfr-setup && ./dfr-run clone --local` (the same for `stream`
and `teardown`). The bootstrap block's last `if` runs `dfr-prepare.sh` at once (to write
`dfr-fetch` and `dfr-run`): to read that one first, paste the block only up to its first `fi`,
read `~/dfr-setup/dfr-prepare.sh`, then paste the rest of the block (from `if grep`).

```bash
mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh
I=<instance-id> R=<region> W=
command -v gunzip > /dev/null || echo "gunzip is missing: install gzip"
if [ -d /opt/dsql-fallback-replicator ]; then
  W="refused: this is the replicator host; paste it in the admin shell"
elif ! aws dsql create-stream \
  --generate-cli-skeleton > /dev/null 2>&1; then
  W="refused: this AWS CLI has no aws dsql create-stream; update it"
elif C=$(aws ssm send-command --region $R --instance-ids $I \
  --document-name AWS-RunShellScript \
  --parameters 'commands=["/usr/local/bin/dfr setup --packed"]' \
  --query Command.CommandId --output text 2>| dfr-fetch.err); then
  L='  ◌ getting the prepare script from the host, up to 1m 40s'
  [ -t 2 ] && printf '%s\r' "$L" >&2
  aws ssm wait command-executed --region $R --command-id $C \
    --instance-id $I 2> /dev/null; [ -t 2 ] && printf '\033[K' >&2
  O=$(aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardOutputContent \
    --output text) &&
  aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardErrorContent \
    --output text --no-cli-pager
  S=$(printf '%s\n' "$O" | base64 --decode 2> /dev/null |
    gunzip -c 2> /dev/null) && printf '%s\n' "$S" > dfr-prepare.sh
elif grep -qE 'xpiredToken|has expired' dfr-fetch.err; then
  W="refused: this shell's AWS credentials expired; renew them"
else fold -s -w 76 dfr-fetch.err
fi
if grep -qs 'dfr-end$' dfr-prepare.sh; then
  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local
else echo "${W:-stopped: no whole script came from the host}"; false; fi
```

It writes `dfr-fetch` and `dfr-run` in `~/dfr-setup`, which get and run every later script. Then
it shows what it creates in this shell's AWS account, and asks: anything but `yes` creates nothing.
Run it again any time: it shows what it would create or update, and asks again.

**You see:**

```
would create in us-east-1, account 111122223333 (billed from now on):
  Kinesis stream   dfr-cdc
  CDC role         dfr-dsql-cdc-fcfbe198
  CDC stream       from DSQL cluster exampleclusterid0123456789
  host policy      dsql-fallback-replicator-fcfbe198 on dfr-host
  parameter group  dfr-fcfbe198

Type yes to create them (Enter cancels): yes
done: 5 AWS resources are created (2m 14s)

next: [admin shell] once the migration's replication has stopped:
    cd ~/dfr-setup && ./dfr-run clone
```

Leave the forward CDC running until the cut over day (Part C). Before then, you can rehearse
Part C with a second clone
([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).

> [!IMPORTANT]
> After a rollback the clone is your production database. MySQL: compare its parameter group
> `dfr-<h8>` with the original's now, except its binlog and GTID settings, `max_allowed_packet`
> and `log_bin_trust_function_creators`. PostgreSQL: it keeps the original's parameter group
> (`rds.logical_replication` on); init names a replication slot.

**If it fails:** its first line says where it stopped and why, its rows what is in place and what
is left, and `next:` what to do and the line that runs it again: do that. For example, when this
shell's AWS credentials have expired:

```
stopped at the Kinesis stream: this shell's AWS credentials expired
  done   nothing yet
  to do  Kinesis stream, CDC role, CDC stream, host policy, parameter group

next: [admin shell] renew this shell's AWS credentials, then run it again:
    cd ~/dfr-setup && ./dfr-run prepare

details: ~/dfr-setup/prepare.log
```

Run again, it shows only what is left. AWS's own words are in the log that `details:` names. When
it prints a line in place of a script, such as `stopped: no whole script came from the host`:
[When the admin shell runs no script](#when-the-admin-shell-runs-no-script).
Details: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### Step 3b. Grant access to an existing database (only with `target.existing`) [admin shell]

With a clone (the default), skip this step. After step 3, run
`cd ~/dfr-setup && ./dfr-run access`. It changes none of the database's settings. Run it again
after a change of `target.port` or the credentials.

**You see:**

```
  ✓ ingress rule sgr-0123456789abcdef0 on sg-0aaa1111bbbb2222c: tcp 3306
    from sg-0ccc3333dddd4444e (tagged dfr:ingress-of=fcfbe198)
  ✓ the replicator host reaches
    app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:3306
  ✓ recorded on the host: config.d/50-access.yaml
  ✓ the host reads the target's secret: AWS has applied its permission

next: [host] see now what app's owner must change (read-only):
    dfr check
then: [host] once nothing replicates from app into DSQL, start replication:
    dfr start

access ready: app, port 3306
```

Near its end it waits until AWS has applied the host's permission to read the secret, 10 minutes at
most, as in step 5.

**Days ahead [host]: `dfr check`.** Run it days before the cut over, not on the day. Give the list
it prints to the database's owner, and run it again once they are done.

**If it fails:** it says `access not done`; its last lines say what to do and give the line that
runs it again: do that.
Details: [runbook, Using an existing database](runbook.md#using-an-existing-database).

---

## Part C. Cut over day

Keep this order: 4 stop the writes and the forward CDC → 5 clone → 6 application to DSQL
(from step 5's `! cutover_at` on) and 7 start replication, in either order → 8 READY.
With `target.existing`, skip step 5: 6 follows 4.

### Step 4. Stop the old writes and the forward CDC

1. Stop the application's writes to the original Aurora cluster.
2. Wait until the migration tool has applied every remaining change to DSQL, then stop its
   replication (its CDC task).

> [!WARNING]
> Do not go on while the migration's replication still runs, with `target.existing` too: the two
> directions would undo each other's changes, and nothing would tell you. Do not stop the DSQL CDC
> stream: that is the one this replicator reads.

### Step 5. Create the clone [admin shell]

After step 4, once the migration's replication has stopped, run it in the admin shell of step 3
(for a first run, another one works too: [A new admin shell](#a-new-admin-shell)). After a host
upgrade, do step 5 of [runbook, (j) Upgrading the replicator](runbook.md#j-upgrading-the-replicator)
before it.

```bash
cd ~/dfr-setup && ./dfr-run clone
```

It shows what it creates and asks. Your `yes` pins `cutover_at` to that moment, before it creates
anything. Once `! cutover_at …` shows, the application may move to DSQL (step 6) while the clone
is created (10 to 20 minutes).

**You see:**

```
$ cd ~/dfr-setup && ./dfr-run clone
would create in us-east-1, account 111122223333 (billed from now on):
  clone            app-fallback of app
  instance         app-fallback-1 (db.r7g.large)
  admin secret     app-fallback's own, managed by RDS
  host policy      dsql-fallback-replicator-target-fcfbe198
  security group   dfr-fallback-db-app-fallback (if needed)

  ! the application must have stopped writing to app
  ! yes pins cutover_at: move the application to DSQL after it, not before

Type yes once the migration's replication has stopped (Enter cancels): yes
  ! cutover_at 04:59 UTC: the application may write to DSQL from now on

done: clone app-fallback is ready (12m 3s)

next: [host] start replication before 2026-12-10 04:53 UTC:
    dfr start
```

Start replication before the time its `next:` names: after it, the first changes the replicator
must read expire from Kinesis. If it says `clone created; 1 item needs you:`, do each item on the
machine it names.

Before `done`, the script waits until AWS has applied the host's permission to read the clone's
secret: 30 seconds or more, 10 minutes at most. If a `!` row says that AWS has not applied it yet
and `dfr start` is refused, wait a few minutes, then run `dfr start` again.

> [!WARNING]
> `cutover_at` must be before the application's first write to DSQL (earlier is safe). If the
> application wrote to DSQL before the script's first run, run it again with an earlier time:
> `cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`.

**If it fails:** its `next:` gives the line that runs it again: do that. It goes on where it
stopped, with the same `cutover_at`. After Ctrl-C or a closed session, run the same line again in
the same admin shell: its `~/dfr-setup` keeps the pin. In another admin shell, paste the block that
`dfr setup tools` prints on the host, then the warning's line above with the first run's time.
When it prints a line in place of the script:
[When the admin shell runs no script](#when-the-admin-shell-runs-no-script).
Details: [runbook, (b) Start order around the cut over](runbook.md#b-start-order-around-the-cut-over).

### Step 6. Move the application to DSQL

Do it as planned. Its writes to DSQL wait in the CDC stream, and the replicator applies them from
step 7. If the application can wait a few minutes, run step 7 first: with nothing written yet,
`dfr start`'s row counts match exactly.

### Step 7. Start replication [host]

```bash
dfr start
```

The first time, it shows what it changes in DSQL and on the clone, which cannot be undone, and
asks: read the list, then type `yes`; any other answer changes nothing. With `target.existing`
the question is `Type yes once the migration's replication has stopped (Enter cancels)`: type
`yes` only once step 4 is done.

**You see:**

```
$ dfr start
would prepare the clone app-fallback for replication (one way):
  new schema       dfr in DSQL, with the table dfr._dfr_canary
  new database     _dfr_meta on the clone
  dropped trigger  app.trg_audit
  dropped trigger  app.trg_stock
  dropped trigger  app.trg_total
  saved            the 3 triggers' definitions (a rollback restores them)

Type yes to prepare it and replicate 12 tables (Enter cancels): yes
done: replication is on

next: [host] wait until every table is compared:
    dfr status --wait
```

**If it fails:** each blocker is a `✗` row, and `next:` gives the command that clears it: do that,
then `dfr start` again. Once the application writes to DSQL (step 6), expect a `✗` row that N of M
tables differ, each by a few rows more in DSQL: run the command under `next:`,
`dfr start --accept-row-count-mismatch`. When the 30-second sample finds records that do not
convert, it stops: read `dfr help conversion_failed`, and run `dfr start --force` only to accept
those records as dead letters.
Details: [runbook, Why replication does not start](runbook.md#why-replication-does-not-start).

### Step 8. Wait until a rollback is possible [host]

```bash
dfr status --wait
```

It waits until every table has been compared with DSQL row by row: hours on a large database.
Ctrl-C ends only the wait. Until then `dfr status` says
`DEGRADED  not ready to roll back yet: comparing tables (1 of 7 done)`: nothing is wrong, a rollback
only has to wait.

**You see:** `READY  replication is current; every table matches DSQL (34m 10s)` (exit 0): a
rollback is possible from now on. The time at the end is how long it waited, from a minute on.

**If it fails:** it ends with another verdict, and its `next:` says what to do.
`DEGRADED  N tables differ, only in rows replication never wrote (34m 10s)` (exit 1) right after
the start usually means DSQL and Aurora already differed at the cut over: read
[When verification reports differences](#when-verification-reports-differences) before you "fix"
it.
Details: [runbook, Reading status](runbook.md#reading-status).

---

## Part D. Day to day

### Reading `status`

`dfr status` says whether replication is current and every table matches DSQL.

**You see:** the verdict and the state on line 1, a `✗` row under it for each problem, and `next:`
when something is yours to do:

```
$ dfr status
READY  replication is current; every table matches DSQL
$ dfr status
DEGRADED  2 tables differ from DSQL, only in rows replication never wrote
  ✗ app.customers and app.orders

next: [host] decide which side is right; read how:
    dfr help verify_mismatch
```

For scripts and your own monitoring, the exit code is the verdict:
[Exit codes of `status`](#exit-codes-of-status).

The replicator recovers by itself from an EC2 restart or a crash, a target failover or short
outage, a rotated secret, a DSQL outage, and Kinesis throttling or resharding: these need nothing
from you.

**If it is not READY:** do what its `next:` says. `dfr status --verbose` adds the figures and
every reason's code; `dfr help process_down` shows a code's row in the runbook. The most common
reasons:

| Reason | Verdict | First action |
|---|---|---|
| `process_down` | BROKEN | `dfr start`, then `dfr logs`; `dfr check` says what stops it |
| `starting` | DEGRADED | `replication is starting`: the replicator has just started; `dfr status --wait` waits until every table is compared |
| `not_verified` | DEGRADED | `not ready to roll back yet`: tables are not compared yet; `dfr status --wait` waits for them |
| `verify_mismatch` | DEGRADED | see "When verification reports differences" below |
| `dry_run_overdue` | note (READY) | no rollback dry run for 30 days: `dfr rollback --dry-run` |

Details: [runbook, Status reasons](runbook.md#status-reasons).

### When verification reports differences

`dfr verify --tables app.orders` compares one table with DSQL now and says in which rows it
differs. Decide **which side is right** before you change anything:

- **It says `including N rows replication wrote`**, or `in rows replication may have written`: a
  replication problem. Wait five minutes without DSQL writes, then check again with
  `dfr verify --tables app.orders --wait-for-replication`. If it stays, follow
  [runbook, Verification](runbook.md#verification).
- **It says `only in rows replication never wrote`**, as `status` does: DSQL and Aurora started
  with different data, for example a column the migration left out (NULL in DSQL). Replication is
  fine. Fix the data where it is wrong.

A rollback refuses such tables until they match. On the rollback day, `force` accepts them, and
the answer is recorded with the rollback.

> [!CAUTION]
> `dfr admin resync --tables ...` makes the target equal to DSQL: it **replaces the target's rows
> with DSQL's, NULLs included, and deletes the rows DSQL lacks**. In the second case it would
> overwrite the target's good values with DSQL's NULLs. Use it only when DSQL holds the right data.

---

## Part E. Rolling back to Aurora

On the day of a real rollback, first stop the application's writes to DSQL, then wait for `READY`,
then run `dfr rollback` in a terminal.

### The dry run (every 30 days)

Run the first one within weeks of the cut over:

```bash
dfr rollback --dry-run
```

It runs every check of a real rollback. It asks nothing and changes nothing but its record.

**You see:** `dry run: a rollback would go ahead (every table matches DSQL)` (exit 0).

**If it fails:** it says `dry run: a rollback now would be refused (…)` (exit 1), with a `✗` row
for each check that fails, and its `next:` says what to do: do that.
`dfr rollback --dry-run --verbose` adds the checks, the trust report and the plan.
Details: [runbook, (l) Rollback dry run](runbook.md#l-rollback-dry-run).

### The real rollback

It cannot be undone: from then on the target belongs to the application.

**1. Stop the application's writes to DSQL**, if DSQL still takes them. Every change committed in
DSQL after the freeze stays there.

**2. Wait for the lag to drop** [host]: `dfr status --wait --verbose` ends once every table is
compared; its `Lag` row says how far replication is behind. If DSQL is down, `Lag` reads
`not measured` and `READY` never comes: watch `dfr status --watch --verbose` instead until every
open shard shows `behind 0.0s`, with replication on. The rollback then needs `force`.

**3. Roll back** [host]:

```bash
dfr rollback
```

It runs the checks, shows what it changes and where, which cannot be undone, then asks two things:

- the reason, recorded with the rollback;
- one word: `rollback`, or `force` when the screen shows `✗` rows of checks that fail and that you
  may accept: your answer is recorded, and what those checks cover is no longer guaranteed.

Check that the Region and the account on its first line are the ones you mean. Anything other than
the word stops it, and nothing changes.

> [!WARNING]
> Run `dfr rollback` in a terminal, without a pipe: otherwise it is only the dry run. Once you have
> typed `rollback`, let it finish: never stop it.

**You see:**

```
$ dfr rollback
would change in us-east-1, account 111122223333 (cannot be undone):
  database     app-fallback becomes the application's
  replication  frozen; what DSQL commits after that stays in DSQL
  trigger      app.trg_audit created again
  trigger      app.trg_stock created again
  trigger      app.trg_total created again

Why do you roll back? (recorded with the rollback): DSQL incident INC-1234
Type rollback to hand the database over (Enter cancels): rollback
done: app-fallback is the application's database now
  ! before it takes the load, set backup retention, readers, monitoring

next: once it is ready, point the application at this writer endpoint:
    app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
```

The trust report, the plan and the steps are in its record only: `dfr logs --activity -n 1 --output`.

**If it fails:** it says `refused: …` and why, and nothing changed; its `next:` says what to do: do
that.

**4. Confirm** [host]: `dfr status` says `FROZEN  rollback completed at <time>`. If it says
`rollback not finished`, a step after the freeze failed: run `dfr rollback` again before you move
the application. It shows what is left, asks, and skips the completed steps.

**5. Keep replication off at boot** [host]:

```bash
dfr stop --disable
```

**6. Make the target production-ready, then move the application to its writer endpoint**
(`target.host`): do what the `!` row of the rollback's last screen says, then point the application
at the endpoint under its `next:`.

Keep `_dfr_meta`: its freeze record stops a replicator started by mistake from writing DSQL's
changes over the application's data. To go back to DSQL later:
[runbook, Returning to DSQL after a rollback](runbook.md#returning-to-dsql-after-a-rollback).
Details: [runbook, (k) Rolling back to Aurora](runbook.md#k-rolling-back-to-aurora).

---

## Part F. Taking the fallback down (runbook (m))

Do this when DSQL is stable and the fallback is no longer needed, or after a rollback once the
application runs on the clone. There are two parts, host first: the host part still needs the
policies the AWS part deletes.

**1. The host part** [host]:

```bash
dfr teardown
```

Without a rollback it first asks whether to delete the clone too: `delete` deletes it in the AWS
part, with a final snapshot; Enter keeps it. After a rollback the clone is the application's
database and stays. Then it shows what it changes, which cannot be undone, and asks for `teardown`.

**You see:**

```
$ dfr teardown
the clone app-fallback: keep it, or delete it with the fallback?
Type delete to delete it too (Enter keeps it): delete

would take the fallback down (cannot be undone):
  stop    replication, and keep it off at boot
  drop    _dfr_meta on the clone, with 3 saved trigger definitions
  drop    the DSQL canary
  delete  the clone app-fallback, in the AWS part
  stays   the original app, the DSQL cluster

Type teardown to take the host part down (Enter cancels): teardown
done: the host part is taken down

next: [admin shell] delete the AWS resources:
    cd ~/dfr-setup && ./dfr-run teardown
```

The saved trigger definitions go with `_dfr_meta`: a clone you keep stays without those triggers.

**If it fails:** do what its `next:` says before the AWS part, even when that is `dfr teardown`
again.

**2. The AWS part** [admin shell]:

```bash
cd ~/dfr-setup && ./dfr-run teardown
```

It shows what it deletes in AWS, which cannot be undone, and asks for `teardown`.

**You see:**

```
$ cd ~/dfr-setup && ./dfr-run teardown
would delete 7 in us-east-1, account 111122223333 (cannot be undone):
  DSQL CDC stream  wxyz2345abcd6789efgh0ijklm
  Kinesis stream   dfr-cdc
  CDC role         dfr-dsql-cdc-fcfbe198
  host policy      dsql-fallback-replicator-fcfbe198
  host policy      dsql-fallback-replicator-target-fcfbe198
  clone            app-fallback (deletion protection off first)
  final snapshot   app-fallback-dfr-final-20270104 (kept, billed)
  parameter group  dfr-fcfbe198
  stays            the original app, the DSQL cluster

Type teardown to delete them (Enter cancels): teardown
done: the fallback is taken down (7 deleted, 14m 47s)
  left  final snapshot app-fallback-dfr-final-20270104 (billed)
  left  the host i-0abc1234def567890 (running)
```

Each `left` row is yours now; 3 below says what to do with each. A clone you kept is one too:
`left  the clone app-fallback (running, deletion protection on)`.

**If it fails:** its first line says `stopped at …` and why, and `next:` gives the line that runs
it again: do that. AWS goes on deleting what it had started to delete; run again, it shows only
what is left and asks again. When it says `refused: another preparation uses these names` (or
`may use these names`): [When the teardown script refuses](#when-the-teardown-script-refuses).
Details: [runbook, (m) Taking the fallback down](runbook.md#m-taking-the-fallback-down).

**3. What is yours to remove, when you no longer need it:**

- the clone you kept and the original cluster, yours to decide on: this tool deletes neither (the
  clone's deletion protection is on);
- the final snapshot of a clone the AWS part deleted, `<clone>-dfr-final-<yyyymmdd>`: it is
  charged for storage until you delete it
  (`aws rds delete-db-cluster-snapshot --db-cluster-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`;
  an RDS instance's:
  `aws rds delete-db-snapshot --db-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`);
- `~/dfr-setup` in the admin shell;
- dfr on the host, once the AWS part in the admin shell ended with
  `done: the fallback is taken down`
  ([runbook (m), step 5](runbook.md#m-taking-the-fallback-down)), or the host itself;
- the SNS topic of the replicator's notices, if you made one;
- the database roles and accounts you made for dfr
  ([runbook (m), step 4](runbook.md#m-taking-the-fallback-down));
- the DSQL canary, if the host part did not drop it: do what `dfr help m` says.

**4. A new fallback on the same host** [host]. Once the AWS part ended with
`done: the fallback is taken down`, `dfr` gives the block that moves the configuration's files
into a dated directory beside them and writes a new configuration:

```
$ dfr
done: the fallback is taken down

next: [host] for a new fallback, move its files away and configure again:
  -- copy from here: 5 lines -----------------------------------------------
    E=/etc/dsql-fallback-replicator
    D=$E/taken-down-20270104-0322 &&
    sudo mkdir "$D" &&
    sudo mv $E/config.yaml $E/config.d "$D"/ &&
    dfr configure
  -- to here ---------------------------------------------------------------
```

Paste the block. If a clone you kept has the new clone's name, the clone's script would use it:
give the new clone another name in `dfr configure`, or delete the old clone if nothing uses it.

> [!WARNING]
> Run `dfr configure` again only once both parts are done: the AWS part reads the configuration
> and refuses another one.

It asks as in step 2 and ends with the block of step 3: go on from there.

---

## Limitations worth knowing

- Nothing alerts you when the replicator or the host stops suddenly (a killed process, a lost
  host): the tool sets up no monitoring outside the replicator. Check `dfr status` regularly, or
  watch the host with your own monitoring (for example the systemd unit
  `dsql-fallback-replicator`, or the EC2 instance's status checks). The replicator's SNS notices
  (`observability.sns_topic_arn`) cover verdict changes and a stop on an error, while it can still
  send them. If replication or the target stays down longer than the Kinesis retention (7 days by
  default), the changes that expire are lost, and the clone is no longer a way back until you
  reload it.
- The target is not transactionally consistent: per row, the latest change wins
  (last-writer-wins). A transaction in flight at the rollback may be partly applied; the trust
  report names those it knows of.
- DDL is not replicated. Make each DSQL schema change on the target too (`dfr shell target --write`),
  then run `dfr admin mapping refresh`.

The full list: [runbook, Known limitations](runbook.md#known-limitations).

---

## Reference

### Commands at a glance

The rows down to the mapping only read. A command that cannot be undone shows what it changes and
asks first.

| When | Command |
|---|---|
| what to do next | `dfr` |
| state | `dfr status` (`--watch`, `--wait` until every table is compared, `--verbose`) |
| would replication start, and why not | `dfr check` |
| logs | `dfr logs` (`-f` follows, `--errors`) |
| what was run on this host, and when | `dfr logs --activity` (`--output`: the last one in full) |
| see the configuration | `dfr config`, `dfr config KEY` |
| the mapping | `dfr status --tables` |
| an SQL shell on the target or on DSQL | `dfr shell target`, `dfr shell dsql`: opened with read-only session settings, a guard against mistakes, not a security boundary; `--write` to change something |
| install or upgrade | `sudo sh ~/dfr/deploy/install.sh` (an upgrade: runbook, Upgrading the replicator) |
| write the configuration | `dfr configure` |
| change the configuration | `dfr config set KEY=VALUE`, `dfr config set-password <variable>` |
| run a script in the admin shell | `cd ~/dfr-setup && ./dfr-run clone` (also `prepare`, `stream`, `teardown`; with `target.existing`, `access`); `cd ~/dfr-setup && ./dfr-fetch clone` only gets it, to read |
| start replication, or apply a configuration change | `dfr start` |
| stop replication | `dfr stop` (`--disable`: also at boot) |
| dry run / roll back | `dfr rollback --dry-run` (only checks and plans) / `dfr rollback`; for scripts, asking nothing: `dfr rollback --apply --yes --reason "..."` |
| compare a table with DSQL | `dfr verify --tables schema.table` |
| make a table equal to DSQL (**overwrites the target**) | `dfr admin resync --tables schema.table` |
| take the fallback down | `dfr teardown`, then `cd ~/dfr-setup && ./dfr-run teardown` |
| all commands; a section of this guide on the host | `dfr --help`, `dfr admin --help`; `dfr help 'Create the clone'` |

### The admin shell's IAM actions

The admin shell's credentials need these actions; `dfr setup admin-policy` on the host prints them
as one IAM policy for this deployment
([runbook, The admin shell's policy](runbook.md#the-admin-shells-policy)).

| Service | Actions |
|---|---|
| Systems Manager | `ssm:SendCommand`, `ssm:GetCommandInvocation`, `ssm:DescribeInstanceInformation` |
| EC2 | `ec2:DescribeSecurityGroups`, `ec2:DescribeSecurityGroupRules`, `ec2:DescribeNetworkInterfaces`, `ec2:CreateSecurityGroup`, `ec2:CreateTags`, `ec2:AuthorizeSecurityGroupIngress`, `ec2:RevokeSecurityGroupIngress`, `ec2:DeleteSecurityGroup` |
| RDS | `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:RestoreDBClusterToPointInTime`, `rds:CreateDBInstance`, `rds:ModifyDBCluster`, `rds:AddTagsToResource`, `rds:CreateDBClusterSnapshot`, `rds:DeleteDBInstance`, `rds:DeleteDBCluster`; an RDS target: `rds:RestoreDBInstanceToPointInTime`, `rds:ModifyDBInstance`, `rds:CreateDBSnapshot` |
| RDS, MySQL only | `rds:DescribeDBClusterParameterGroups`, `rds:DescribeDBClusterParameters`, `rds:CreateDBClusterParameterGroup`, `rds:ModifyDBClusterParameterGroup`, `rds:DeleteDBClusterParameterGroup` (RDS for MySQL: on a `DBParameterGroup`) |
| Secrets Manager, KMS | `secretsmanager:CreateSecret`, `secretsmanager:TagResource`, `secretsmanager:DescribeSecret`, `kms:DescribeKey`; an original with a customer managed key: `kms:CreateGrant`, through RDS only |
| IAM | `iam:GetRole`, `iam:CreateRole`, `iam:UpdateAssumeRolePolicy`, `iam:GetRolePolicy`, `iam:PutRolePolicy`, `iam:ListRolePolicies`, `iam:ListAttachedRolePolicies`, `iam:DeleteRolePolicy`, `iam:DeleteRole`; `iam:PassRole` to `dsql.amazonaws.com` (the CDC role) and `monitoring.rds.amazonaws.com` (Enhanced Monitoring) |
| Kinesis | `kinesis:DescribeStreamSummary`, `kinesis:CreateStream`, `kinesis:UpdateMaxRecordSize`, `kinesis:IncreaseStreamRetentionPeriod`, `kinesis:StartStreamEncryption`, `kinesis:DescribeStream`, `kinesis:DeleteStream` |
| Aurora DSQL | `dsql:CreateStream`, `dsql:GetStream`, `dsql:ListStreams`, `dsql:DeleteStream` |
| CloudFormation (`DescribeStacks` and `DeleteStack`: every teardown; the rest only for the template `dfr setup cloudformation` prints in place of step 3's script) | `cloudformation:CreateChangeSet`, `cloudformation:DescribeChangeSet`, `cloudformation:ExecuteChangeSet`, `cloudformation:DescribeStacks`, `cloudformation:DescribeStackEvents`, `cloudformation:DeleteStack` |

### Idle sessions

A script in the admin shell cut off by an idle session continues when you run the same line again
in the same Region. On the host, run a long command in tmux (`sudo dnf install -y tmux`), or raise
Session Manager's idle session timeout for the account and Region (up to 60 minutes; ask its
owner, and set it back after).
Details: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### A new admin shell

The tools `dfr-fetch` and `dfr-run` live in `~/dfr-setup` on one machine only. In CloudShell they
are in one Region only, and CloudShell deletes them after 120 days without a session. Never use a
CloudShell VPC environment: it keeps nothing. For another PC or person, or another Region, run
`dfr setup tools` on the host, then paste the block it prints in the new admin shell.
`dfr setup clone`, `dfr setup stream` and `dfr setup teardown` print a block that writes the tools
first, then runs the step (`./dfr-run clone` and the others). When such a block cannot run, it says
what the bootstrap block of step 3 says
([When the admin shell runs no script](#when-the-admin-shell-runs-no-script)).

### When the admin shell runs no script

What the block, `./dfr-run` or `./dfr-fetch` can print in place of a script:

| You see | Meaning and action |
|---|---|
| `stopped: no whole script came from the host` | fix the error above it, if any (with none, the host did not answer in time, or this shell's `base64 --decode` failed: use CloudShell), then paste the block again |
| `refused: this is the replicator host; paste it in the admin shell` | you pasted it on the host: paste it in the admin shell (AWS CloudShell, or a PC with AWS credentials) |
| `refused: this AWS CLI has no aws dsql create-stream; update it` | install or update the AWS CLI v2, then paste the block again |
| `gunzip is missing: install gzip` (from `./dfr-fetch`: `dfr-fetch needs base64 --decode and gunzip, which this shell lacks`) | install gzip, or use CloudShell, then paste the block again |
| `error: unrecognized arguments: --packed` | the host is older than the block: copy the block from the host's own `dfr configure` output, or upgrade the host ([runbook (j)](runbook.md#j-upgrading-the-replicator)); ignore the host's `next:` line |
| `error: the <form> script is N bytes, too long to come unpacked through Session Manager` | this shell's tools are older than the host: paste the block it prints, then the command under its `then:` if it has one |
| `this shell's clock is off (it reads 09:41 UTC)`, with `next: [admin shell] set this shell's clock right, then run it again` | this shell's clock is more than 5 minutes off: set it (WSL2: `sudo hwclock -s`; macOS: `sudo sntp -sS time.apple.com`; Linux: `sudo chronyc makestep` or `sudo timedatectl set-ntp true`), then run it again |

### A database that exists now (`target.existing`)

After you answer 2 at `Where does the replicator write?`, `dfr configure` asks for the database's
writer endpoint and a secret: give the master user's secret for now. Step 3b refuses it and prints
how to make a dedicated account and switch to it (`dfr setup sql`).
Details: [runbook, Using an existing database](runbook.md#using-an-existing-database).

### Exit codes of `status`

The exit code of `dfr status` is its verdict, for scripts and your own monitoring:

| Verdict | Exit code | Meaning |
|---|---|---|
| READY | 0 | replication is current and every table matches DSQL |
| DEGRADED | 1 | replication runs; a rollback has to wait: something needs a look, or tables are not compared yet |
| BROKEN | 2 | replication cannot be trusted right now: act |
| UNAVAILABLE | 3 | no status (configuration error, target unreachable), replication has not started yet, or the fallback is taken down |
| FROZEN | 4 | the rollback is done: the target belongs to the application |

### When the teardown script refuses

`refused: another preparation uses these names`, with a `! kept:` row and no `next:`: this script
is an older copy, and it deleted nothing. Nothing is left to do for it. To take the later
deployment down too, run its own host part first, then a fresh
`cd ~/dfr-setup && ./dfr-run teardown`. Never run an older copy with
`./dfr-run teardown --local`.

`may use these names` means it could not read when one of them was made. Either an RDS instance is
still being created (run it again once it is available), or `~/.aws/config` sets a
`cli_timestamp_format` other than `iso8601` or `wire` (set it to one of them).
