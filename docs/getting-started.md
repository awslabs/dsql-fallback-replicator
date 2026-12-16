# Getting started with dsql-fallback-replicator

A step-by-step guide for first-time operators. Follow the steps in order.

> [!IMPORTANT]
> This is an open-source project, not an AWS service, and it is not supported through AWS Support.
> It is provided as is under the Apache License 2.0. Before you use it in a production migration,
> review and test it in your own environment, including a rollback dry run
> (`dfr rollback --dry-run`), and work with your security and legal teams to meet your
> organization's security, regulatory and compliance requirements.

- The reference is [runbook.md](runbook.md). Korean version:
  [getting-started.ko.md](getting-started.ko.md).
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
original") stays as it was: a second way back. In the configuration, `source.*` is Aurora DSQL.
The replicator is one process on the host, `run`. Every `dfr` command runs there, and `dfr`
alone says what to do next.

### Three things to know

1. **Order matters.** Create the CDC stream days before the cut over (step 3): it captures only
   changes committed after it is `ACTIVE`. Stop the migration's own replication into DSQL (its
   "forward CDC") in step 4, before `dfr start`. Never stop the DSQL CDC stream.
2. **The Kinesis retention (168 hours by default) is your downtime budget:** a longer stop of the
   replicator or the target loses the changes in between (see "Limitations worth knowing"). If a stop
   may last longer, raise the retention
   ([runbook, Downtime tolerance and Kinesis retention](runbook.md#downtime-tolerance-and-kinesis-retention)).
3. **A rollback can lose what the replication lag holds** (the RPO): stop the application's
   writes to DSQL and let the lag drop first.

### Prerequisites

| Item | Requirement |
|---|---|
| Original Aurora | Aurora PostgreSQL 15+ or Aurora MySQL 3.x+ (or RDS for PostgreSQL 15+ / MySQL 8.0.23+); a primary key on every replicated table; on PostgreSQL, all of them in one database |
| Aurora DSQL | admin access; fewer than 5 CDC streams on the cluster; the same account and Region as everything below |
| Replicator host | EC2, Amazon Linux 2023, 2 vCPUs or more (c7g.large), with an instance role and no access keys; a **Session Manager managed node** in a VPC that reaches the target; outbound HTTPS to Kinesis, Secrets Manager, CloudWatch, Systems Manager and the DSQL API, port 5432 to the DSQL endpoint, and HTTPS to github.com and PyPI (or your mirror) |
| Admin shell | AWS CloudShell or your workstation, with an AWS CLI v2 where `aws dsql create-stream help` works, `base64 --decode` and `gunzip` (Windows: WSL or CloudShell), and the credentials below. A script cut off by an idle session continues when you run the same line again in the same Region. On the host, run a long command in tmux (`sudo dnf install -y tmux`), or raise Session Manager's idle session timeout for the account and Region (up to 60 minutes; ask its owner, and set it back after) |

The admin shell's credentials need these actions. After step 2, `dfr setup admin-policy` on the
host prints them as one IAM policy for this deployment, without applying it. Have your IAM team
attach it before step 3 ([runbook, The admin shell's policy](runbook.md#the-admin-shells-policy)).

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

### Where each command runs

| Mark | Machine | Shell |
|---|---|---|
| **[admin shell]** | AWS CloudShell or your workstation, with admin AWS credentials | bash in CloudShell; often zsh on a Mac |
| **[host]** | the replicator host (EC2), over Session Manager (or SSH) | bash. Session Manager starts `sh`: type `bash` first |

The screens use the same marks. To read a section a screen cites, such as
`(getting started, Create the clone)`, type `dfr help 'Create the clone'` on the host. A runbook
letter or code works too: `dfr help m`, `dfr help no_clone`.

**A new admin shell.** The tools `dfr-fetch` and `dfr-run` live in `~/dfr-setup` on one machine
only. In CloudShell they are in one Region only, and CloudShell deletes them after 120 days without
a session. Never use a CloudShell VPC environment: it keeps nothing. For another PC or
person, or another Region, run `dfr setup tools` on the host, then paste the block it prints in the
new admin shell. `dfr setup clone`, `dfr setup stream` and `dfr setup teardown` print a block that
writes the tools first, then runs the step (`./dfr-run clone` and the others).
`More: on this host, dfr setup tools` means: type it on the host.

### Your values

`dfr configure` (step 2) asks for these; every later command is printed with them filled in.

| Value | Where it comes from |
|---|---|
| DSQL cluster id | the DSQL console, or `aws dsql list-clusters` |
| original cluster's writer endpoint | the RDS console (Connectivity), or `aws rds describe-db-clusters --query "DBClusters[].Endpoint"` |
| admin user secret | the original's **Master credentials ARN** (RDS console, Configuration); no such secret: [Database accounts](runbook.md#database-accounts) |
| with a database that exists now (`target.existing`, step 3b): its writer endpoint and a secret | the master user's, for now: step 3b refuses it and prints how to make and switch to a dedicated account (`dfr setup sql`) |
| schemas to replicate | each DSQL schema (on MySQL, database) whose tables the target has |
| SNS topic (optional) | a topic of yours for notices; empty: nobody is told |

---

## Part B. Preparation (days before the cut over)

### Step 1. Install on the host [host]

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

This clones the default branch's newest commit; once the repository has release tags,
[runbook, (j) Upgrading the replicator](runbook.md#j-upgrading-the-replicator) says how to pin
one. Then install:

```bash
sudo sh ~/dfr/deploy/install.sh
```

It installs the replicator, the `dfr` command and the service, and starts nothing.

**You see:**

```
installing the replicator and its dependencies (pip)
installing psql (dnf)
installed: dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)

next: write the configuration (getting started, Write the configuration):
    dfr configure
```

**If it fails:** it says `install.sh stopped at <step>: <why>; nothing was started`, and its last
lines say what to do and give the line that runs it again: do that. `git clone` cannot connect:
give the host outbound HTTPS to github.com and PyPI (or a mirror), or install from a bundle built
elsewhere.
Details: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### Step 2. Write the configuration [host]

On a host whose fallback was taken down, first move `config.yaml` and `config.d` away (Part F, 4).

```bash
dfr configure
```

With `target.existing`, answer 2 at `Where does the replicator write?`: no clone is made, and
step 3b follows step 3.

**You see:**

```
$ dfr configure
Answers in [brackets] are the defaults: press Enter to take them.
Target engine (aurora-mysql or aurora-postgresql): aurora-mysql
…
  target.engine                  aurora-mysql
  target.host
    app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
  target.clone_of                app
  target.credentials.secret_arn
    arn:aws:secretsmanager:us-east-1:111122223333:secret:rds!cluster-0a1b2c3d-AbC123
  source.cluster_id              exampleclusterid0123456789
  source.kinesis_stream_arn
    arn:aws:kinesis:us-east-1:111122223333:stream/dfr-cdc
  source.database_role           admin
  mapping.include_schemas        [app]
  policy.fractional_seconds      round
  observability.sns_topic_arn    (none: nobody is told)

Type yes to write config.yaml (nothing changes in AWS), or no to stop: yes
✓ configuration written: /etc/dsql-fallback-replicator/config.yaml

next: [admin shell] create the AWS resources, with admin AWS credentials, on
your PC or in CloudShell (getting started, Create the AWS resources):
  -- copy from here: 28 lines ----------------------------------------------
    mkdir -p ~/dfr-setup && cd ~/dfr-setup && rm -f dfr-prepare.sh
    …
  -- to here ---------------------------------------------------------------
```

The tool puts each block of two or more lines to copy between `-- copy from here: <n> lines` and
`-- to here`: copy the lines between the two markers. A command that asks is always the last line of
its block. Paste the block, answer, then paste the block under `then:`. In a terminal the commands
are bold, and `next:`, the machine tags and the marks are in color.

To change a value later, use `dfr config set KEY=VALUE`, not an editor.

**If it fails:** its last lines say what to do: do that.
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
I=<instance-id> R=<region>
command -v gunzip > /dev/null || echo "gunzip is missing: install gzip"
if [ -d /opt/dsql-fallback-replicator ]; then
  echo "this is the replicator host: paste the block in the admin shell"
  echo "(AWS CloudShell, or a PC with AWS credentials), not here"
elif ! aws dsql create-stream \
  --generate-cli-skeleton > /dev/null 2>&1; then
  echo "this shell has no aws dsql create-stream:"
  echo "install or update the AWS CLI v2, then paste the block again"
elif C=$(aws ssm send-command --region $R --instance-ids $I \
  --document-name AWS-RunShellScript \
  --parameters 'commands=["/usr/local/bin/dfr setup --packed"]' \
  --query Command.CommandId --output text); then
  aws ssm wait command-executed --region $R --command-id $C \
    --instance-id $I 2> /dev/null
  O=$(aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardOutputContent \
    --output text) &&
  aws ssm get-command-invocation --region $R --command-id $C \
    --instance-id $I --query StandardErrorContent \
    --output text --no-cli-pager
  S=$(printf '%s\n' "$O" | base64 --decode 2> /dev/null |
    gunzip -c 2> /dev/null) && printf '%s\n' "$S" > dfr-prepare.sh
fi
if grep -qs 'dfr-end$' dfr-prepare.sh; then
  DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run prepare --local
else echo "nothing ran: no whole script came from the host"; false; fi
```

It writes `dfr-fetch` and `dfr-run`, which get and run every later script, then shows the
preparation script and asks:

```
dfr-fetch and dfr-run written in ~/dfr-setup

dfr-run: dfr-prepare.sh, the copy fetched at 05:02 UTC
# dsql-fallback-replicator 0.1.0: the AWS preparation for
# /etc/dsql-fallback-replicator/config.yaml

the values it runs with (NAME=value in front of ./dfr-run changes one):
  REGION=us-east-1
  DSQL_CLUSTER=exampleclusterid0123456789
  REPLICATOR_ROLE=dfr-host
  SOURCE_CLUSTER=app

it creates or updates: the Kinesis stream, the CDC role and stream, the
host's base policy and, for a MySQL clone, its parameter group

Type yes to run dfr-prepare.sh: yes
dfr-run: running dfr-prepare.sh (logged to ~/dfr-setup/prepare.log)
```

A red `<placeholder>` is a value to fill in: put its `NAME=value` in front of `./dfr-run`, as in
`cd ~/dfr-setup && REPLICATOR_ROLE='<role>' ./dfr-run prepare`.

**You see:**

```
dfr-prepare.sh: AWS preparation of DSQL cluster exampleclusterid0123456789
in us-east-1, for /etc/dsql-fallback-replicator/config.yaml

  ✓ the Kinesis stream dfr-cdc: created; records up to 10 MiB, kept 168h,
    encrypted
  …

next: on the cut over day, once the migration's replication has stopped,
create the clone here (getting started, Create the clone):
    cd ~/dfr-setup && ./dfr-run clone

preparation done
```

Leave the forward CDC running until the cut over day (Part C). Before then, you can rehearse
Part C with a second clone
([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).

> [!IMPORTANT]
> After a rollback the clone is your production database. MySQL: compare its parameter group `dfr-<h8>` with the
> original's now, except its binlog and GTID settings, `max_allowed_packet` and `log_bin_trust_function_creators`.
> PostgreSQL: it keeps the original's parameter group (`rds.logical_replication` on); init names a replication slot.

**If it fails:** it ends `preparation not done:`, and its last lines say what to do and give the
line that runs it again: do that. For example, when this shell's AWS credentials have expired:

```
  ✗ could not ask AWS about dfr-cdc (this step changed nothing):
    An error occurred (ExpiredTokenException) when calling the
    DescribeStreamSummary operation: The security token included in the
    request is expired

next: renew this shell's AWS credentials, then run it again
(it continues from there):
    cd ~/dfr-setup && ./dfr-run prepare

preparation not done: stopped at the Kinesis stream
```

What the block, `./dfr-run` or `./dfr-fetch` can print in place of a script:

| You see | Meaning and action |
|---|---|
| `nothing ran: no whole script came from the host` | fix the error above it, if any (with none, the host did not answer in time, or this shell's `base64 --decode` failed: use CloudShell), then paste the block again |
| `gunzip is missing: install gzip` (from `./dfr-fetch`: `dfr-fetch needs base64 --decode and gunzip, which this shell lacks`) | install gzip, or use CloudShell, then paste the block again |
| `error: unrecognized arguments: --packed` | the host is older than the block: copy the block from the host's own `dfr configure` output, or upgrade the host ([runbook (j)](runbook.md#j-upgrading-the-replicator)); ignore the host's `next:` line |
| `error: the <form> script is N bytes, too long to come unpacked through Session Manager` | this shell's tools are older than the host: paste the block it prints, then the command under its `then:` if it has one |
| `next: set this shell's clock right (it reads 09:41 UTC), then run it again` | this shell's clock is more than 5 minutes off: set it (WSL2: `sudo hwclock -s`; macOS: `sudo sntp -sS time.apple.com`; Linux: `sudo chronyc makestep` or `sudo timedatectl set-ntp true`), then run it again |

Details: [runbook, (a) Infrastructure](runbook.md#a-infrastructure).

### Step 3b. Grant access to an existing database (only with `target.existing`) [admin shell]

With a clone (the default), skip this step. After step 3, run
`cd ~/dfr-setup && ./dfr-run access`. It changes none of the database's settings: it writes the
host's target policy, records the access on the host and adds at most one tagged ingress rule. Run
it again after a change of `target.port` or the credentials.

**You see:**

```
  ✓ ingress rule sgr-0123456789abcdef0 on sg-0aaa1111bbbb2222c: tcp 3306
    from sg-0ccc3333dddd4444e (tagged dfr:ingress-of=fcfbe198)
  ✓ the replicator host reaches
    app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:3306
  ✓ recorded on the host: config.d/50-access.yaml

next: [host] see now what app's owner must change (read-only):
    dfr check
then: [host] once nothing replicates from app into DSQL, start replication:
    dfr start

access ready: app, port 3306
```

**Days ahead [host]: `dfr check`.** Run it days before the cut over, not on the day. Give the list
it prints to the database's owner, and run it again once they are done.

**If it fails:** it says `access not done`, and its last lines say what to do and give the line
that runs it again: do that. When the host cannot reach the database's port, that line has
`INGRESS_GROUP=<security-group-id>` in front of `./dfr-run access`: it adds the rule.
Details: [runbook, Using an existing database](runbook.md#using-an-existing-database).

---

## Part C. Cut over day

Keep this order: 4 stop the writes and the forward CDC → 5 clone → 6 application to DSQL
(from step 5's `✓ cutover_at` on) and 7 start replication, in either order → 8 READY.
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

Use the admin shell of step 3. For a first run, another one works too: paste the block that
`dfr setup clone` prints on the host. If the host was upgraded since step 3, run `dfr` on the host
first. If this shell's tools are older, it gives a block that writes them again.

```bash
cd ~/dfr-setup && ./dfr-run clone
```

It shows the values the script runs with and what it creates, and asks:

```
dfr-run: got dfr-clone.sh from i-0abc1234def567890 (us-east-1)
# dsql-fallback-replicator 0.1.0: the fallback target for
# /etc/dsql-fallback-replicator/config.yaml, once the migration finished

the values it runs with (NAME=value in front of ./dfr-run changes one):
  REGION=us-east-1
  REPLICATOR_ROLE=dfr-host
  HOST_INSTANCE=i-0abc1234def567890
  HOST_GROUPS='sg-0aaa1111bbbb2222c sg-0ddd3333eeee4444f'
  SOURCE_CLUSTER=app
  FALLBACK_CLUSTER=app-fallback

it creates: the clone and its instance (they cost from now on), its own
admin user secret if a configured one is RDS-managed, the host's target
policy for a secret or IAM, a security group if the host cannot reach the
clone; it pins cutover_at and writes the host's config.d/50-clone.yaml

Type yes to run dfr-clone.sh: yes
dfr-run: running dfr-clone.sh (logged to ~/dfr-setup/clone.log)
```

Before it creates anything, it pins `cutover_at`, the time of its first run. Once `✓ cutover_at …`
shows, the application may move to DSQL (step 6) while the clone is created (10 to 20 minutes).

**You see:**

```
  ✓ written to the host's config.d/50-clone.yaml: target.host,
    target.credentials.secret_arn, baseline.start, baseline.cutover_at

next: [host] start replication (getting started, Start replication):
    dfr start

clone ready: app-fallback
```

If it says `clone created; 1 item needs you:`, do each item on the machine it names.

> [!WARNING]
> `cutover_at` must be before the application's first write to DSQL (earlier is safe). If the
> application wrote to DSQL before the script's first run, run it again with an earlier time:
> `cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`.

**If it fails:** it ends `clone not ready:`, and its last lines say what to do and give the line
that runs it again: do that. It goes on where it stopped, with the same `cutover_at`. After Ctrl-C
or a closed session, run the same line again in the same admin shell: its `~/dfr-setup` keeps the
pin. In another admin shell, paste the block that `dfr setup tools` prints on the host, then the
box's line above with the first run's time. What `./dfr-run` can print in place of the script: see
the table in step 3. A host screen that says `this host may not read the target's secret` sends you
here: run `cd ~/dfr-setup && ./dfr-run clone` again, which lets the host's role read it.
Details: [runbook, (b) Start order around the cut over](runbook.md#b-start-order-around-the-cut-over).

### Step 6. Move the application to DSQL

Do it as planned. The application's writes to DSQL collect in the CDC stream, and `run` applies
them from step 7.

If the application can wait a few minutes, run step 7 first: with nothing written yet, `dfr start`'s
row counts match exactly.

### Step 7. Start replication [host]

```bash
dfr start
```

At its question, type `yes` only when the items under it are true (step 4); any other answer
changes nothing. With `target.existing` it asks for the database's name instead of `yes`.

**You see:**

```
$ dfr start
start: the target is not prepared yet: init prepares it first

init would change:
  in DSQL
    create the schema dfr and its canary table dfr._dfr_canary
  on the clone app-fallback of app
    create _dfr_meta (schema version 2)
    record the stream identity
    save and drop 3 MySQL triggers (a rollback creates them again):
      app.trg_audit, app.trg_stock, app.trg_total

once init passes: the check, a 30s sample of the conversion, then run starts
(also at boot) and reads from 5m before cutover_at 2026-12-03 04:59 UTC

Has the migration from Aurora to DSQL finished? The target is the clone
app-fallback of app in us-east-1.
  - the application no longer writes to the original Aurora cluster
  - the migration's replication into DSQL (a DMS task or an MSK Connect
    connector) applied its last change and is stopped

Type yes to confirm the migration has finished, make the changes above and
start replication of 12 tables, or press Enter to stop: yes
  ✓ init passed
  ✓ the check passed
  ✓ 1,204 records of 12 tables converted, none failed
started: run is running (pid 41234, since 05:12 UTC)

next: wait until replication is current (READY):
    dfr status --wait
```

**If it fails:** it says `not started:`, and each item that blocks it (`✗`) says what to do after
`→`, with its command: do that, then `dfr start` again. Once the application writes to DSQL
(step 6), expect `✗ baseline  N of M tables differ, each by a few rows more in DSQL`: run the
command under it, `dfr start --accept-row-count-mismatch`.
When the 30-second sample finds records that do not convert, it asks for `force`. Type it only if
you accept those records as dead letters; otherwise press Enter and fix what the item names.
Details: [runbook, Why run does not start](runbook.md#why-run-does-not-start).

### Step 8. Wait until a rollback is possible [host]

```bash
dfr status --wait
```

Ctrl-C ends only the wait; the service keeps running.

**You see:** within minutes `READY  replication is current; N of M tables not verified yet: …`,
which ends the wait. Then do what its `next:` says while the first verification compares every
table row by row (hours on a large database). The step is done at
`READY  replication is current (lag 1.8s): safe to roll back`.

**If it fails:** the wait ends without READY, and each reason on the last screen says what to do.
`verify_mismatch` right after the start usually means DSQL and Aurora already differed at the cut
over: read [When verification reports differences](#when-verification-reports-differences) before
you "fix" it.
Details: [runbook, Reading status](runbook.md#reading-status).

---

## Part D. Day to day

### Reading `status`

`dfr status` says whether a rollback is safe now.

**You see:** the verdict first, then each reason with its code in brackets:

```
$ dfr status
READY  replication is current (lag 1.8s): safe to roll back
  · notices  no SNS topic: nobody is told when the verdict changes
More: dfr status --verbose
$ dfr status
DEGRADED  replication running; check 2 items before a rollback
  ! holds         3 records wait on a UNIQUE conflict [hold]
                  → wait a few minutes; for one that stays, see the holds:
    dfr status --verbose
  ! dead letters  1 dead-letter record is pending [dlq_pending]
                  → see the dead letters:
    dfr admin dlq

More: dfr status --verbose
```

The exit code is the verdict, for scripts and your own monitoring:

| Verdict | Exit code | Meaning |
|---|---|---|
| READY | 0 | replication is current |
| DEGRADED | 1 | replication runs; something needs a look before a rollback |
| BROKEN | 2 | replication cannot be trusted right now: act |
| UNAVAILABLE | 3 | no status (configuration error, target unreachable) |
| FROZEN | 4 | the rollback is done: the target belongs to the application |

`run` recovers by itself from an EC2 restart or a crash, a target failover or short outage, a
rotated secret, a DSQL outage, and Kinesis throttling or resharding: these need nothing from you.

**If it is not READY:** do what each reason's `→` line says. `dfr help process_down` shows a
code's row in the runbook. The most common reasons:

| Reason | Verdict | First action |
|---|---|---|
| `process_down` | BROKEN | `dfr start`, then `dfr logs`; `dfr check` says what stops it |
| `starting` | DEGRADED | `run` has just started and judges replication within a minute: `dfr status --wait` ends once it is READY |
| `verify_mismatch` | DEGRADED | see "When verification reports differences" below |
| `dry_run_overdue` | note (READY) | no rollback dry run for 30 days: `dfr rollback --dry-run` |

Details: [runbook, Status reasons](runbook.md#status-reasons).

### When verification reports differences

`dfr verify --tables app.orders` compares one table with DSQL now and shows the columns that
differ. Decide **which side is right** before you change anything:

- **Rows changed since the cut over differ:** a replication problem. Wait five minutes without
  DSQL writes, then check again with `dfr verify --tables app.orders --wait-for-replication`. If
  it stays, follow [runbook, Verification](runbook.md#verification).
- **Only rows nobody changed since the cut over differ**, in the same columns, and verify's item
  ends `; none on a row the replicator wrote`. DSQL and Aurora started with different data, for
  example a column the migration left out (NULL in DSQL). Replication is fine. Fix the data where
  it is wrong.

> [!CAUTION]
> `dfr admin resync --tables ...` makes the target equal to DSQL: it **replaces the target's rows
> with DSQL's, NULLs included, and deletes the rows DSQL lacks**. In the second case it would
> overwrite the target's good values with DSQL's NULLs. Use it only when DSQL holds the right data.

---

## Part E. Rolling back to Aurora

On the day of a real rollback, first stop the application's writes to DSQL, then wait for `READY`,
then run `dfr rollback` in a terminal.

### The dry run (every 30 days)

A rollback that was never tried cannot be trusted. Run the first one within weeks of the
cut over:

```bash
dfr rollback --dry-run
```

It runs every check of a real rollback and shows the plan. It asks nothing and changes nothing but
its record.

**You see:** `dry run recorded: rollback would proceed` (exit 0).

**If it fails:** it says `dry run recorded: rollback would refuse` (exit 1), and its last lines say
what to do: do that.
Details: [runbook, (l) Rollback dry run](runbook.md#l-rollback-dry-run).

### The real rollback

It cannot be undone: from then on the target belongs to the application.

**1. Stop the application's writes to DSQL**, if DSQL still takes them. Every change committed in
DSQL after the freeze stays there.

**2. Wait for the lag to drop** [host]: `dfr status --wait --verbose` ends once it says `READY`. If
DSQL is down, `Lag` reads `not measured` and `READY` never comes: watch
`dfr status --watch --verbose` instead until every open shard shows `behind 0.0s`, with `run`
running. The rollback then needs `force`.

**3. Roll back** [host]:

```bash
dfr rollback
```

It shows its checks, each `✗` with what to do, then asks one question at a time:

- `verify`, when tables are not verified since their reload or their match is old: it compares
  them with DSQL now;
- `force`, when a check fails that you may accept: your answer is recorded, and what that check
  covers is no longer guaranteed;
- the reason, recorded with the rollback;
- `rollback`, after a question that names the target (its cluster id, Region and account): check
  that it is the one you mean.

Anything other than the word stops it, and nothing changes.

> [!WARNING]
> Run `dfr rollback` in a terminal, without a pipe: otherwise it is only the dry run. Once you have
> typed `rollback`, let it finish: never stop it.

**You see:**

```
$ dfr rollback
rollback would proceed (checks took 4s)
trust report: 4 tables verified, the oldest match 11:24 UTC

plan:
  · first, freeze replication: run stops (exit code 4) and app-fallback
    (us-east-1, account 111122223333) belongs to the application
  · nothing to change in the target's sequences or triggers

Why do you roll back? (recorded with the rollback): DSQL incident INC-1234
Type rollback to freeze replication and hand app-fallback
(us-east-1, account 111122223333) to the application,
or press Enter to stop: rollback
rollback complete: the target is the application's database now
  ! target  app-fallback.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:
            deletion protection is on (dfr setup clone); before it takes the
            load: backup retention, readers, monitoring
            (runbook, Rolling back to Aurora)

next: keep the replicator off at boot, make the target production-ready (the
target item above), then point the application at it:
    dfr stop --disable

More: dfr rollback --verbose
```

**If it fails:** it says `rollback refused: …; nothing changed`, and its last lines say what to do:
do that.

**4. Confirm** [host]: `dfr status` says `FROZEN  rollback completed at <time>`. If it says
`rollback not finished`, a step after the freeze failed: run `dfr rollback` again before you move
the application. It shows what is left, asks, and skips the completed steps.

**5. Keep `run` off at boot** [host]:

```bash
dfr stop --disable
```

**6. Make the target production-ready, then move the application to its writer endpoint**
(`target.host`): do what the `! target` item on the rollback's last screen says.

Keep `_dfr_meta`: its freeze record stops a `run` started by mistake from writing DSQL's changes
over the application's data. To go back to DSQL later:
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

Without a rollback it first asks whether to delete the clone too. After a rollback the clone is
the application's database and stays.

**You see:**

```
host part done: run is off, _dfr_meta and the DSQL canary are dropped;
the final reports are in /var/lib/dsql-fallback-replicator

next: [admin shell] take the AWS part down; it shows what it deletes, then
asks (getting started, Taking the fallback down):
    cd ~/dfr-setup && ./dfr-run teardown

More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a
      new admin shell: another PC or person, or CloudShell in
      another Region)
```

**If it fails:** do what its last lines say before the AWS part, even when that is `dfr teardown`
again.

**2. The AWS part** [admin shell]:

```bash
cd ~/dfr-setup && ./dfr-run teardown
```

**You see:** `teardown done: …`, with what `stays (not touched)`; 3 below says what to do with each.

**If it fails:** it ends `teardown not done: stopped at …`, and its last lines say what to do and
give the line that runs it again (it skips what is gone): do that.

`teardown not done: another preparation uses these names`: this script is an older copy, and it
deleted nothing. Nothing is left to do for it. To take the later deployment down too, run its own
host part first, then a fresh `cd ~/dfr-setup && ./dfr-run teardown`. Never run an older copy with
`./dfr-run teardown --local`. `may use these names` means it could not read when one of them was
made. Either an RDS instance is still being created (run it again once it is available), or
`~/.aws/config` sets a `cli_timestamp_format` other than `iso8601` or `wire` (set it to one of them).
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
- dfr on the host, once `dfr` says both parts are done
  ([runbook (m), step 5](runbook.md#m-taking-the-fallback-down)), or the host itself;
- the SNS topic of `run`'s notices, if you made one;
- the database roles and accounts you made for dfr
  ([runbook (m), step 4](runbook.md#m-taking-the-fallback-down));
- the DSQL canary, if the host part did not drop it: do what the AWS part's item on it says.

**4. A new fallback on the same host** [host]. Once both parts are done, `dfr` says so:

```
taken down: both parts are done; nothing is left to do

More: a new fallback: move config.yaml and config.d away, then dfr configure
```

Move them away, then write a new configuration. If a clone you kept has the new clone's name, the
clone's script would use it: give the new clone another name in `dfr configure`, or delete the old
clone if nothing uses it.

> [!WARNING]
> Run `dfr configure` again only once both parts are done: the AWS part reads the configuration
> and refuses another one.

```bash
D=/etc/dsql-fallback-replicator/taken-down-$(date -u +%Y%m%d-%H%M)
sudo mkdir "$D"
sudo mv /etc/dsql-fallback-replicator/config.yaml /etc/dsql-fallback-replicator/config.d "$D"/
dfr configure
```

It asks as in step 2, and `dfr` then says `not yet: the AWS preparation is not done (…)`: go on
from step 3.

---

## Limitations worth knowing

- Nothing alerts you when `run` or the host stops: the tool sets up no monitoring outside `run`.
  Check `dfr status` regularly, or watch the host with your own monitoring (for example the
  systemd unit `dsql-fallback-replicator`, or the EC2 instance's status checks). `run`'s SNS
  notices (`observability.sns_topic_arn`) cover verdict changes while `run` is alive. If `run`
  stays down longer than the Kinesis retention (7 days by default), the changes in between are
  lost and the clone is no longer a way back.
- The target is not transactionally consistent: per row, the latest change wins
  (last-writer-wins). A transaction in flight at the rollback may be partly applied; the trust
  report names it.
- DDL is not replicated. Make each DSQL schema change on the target too (`dfr shell target --write`),
  then run `dfr admin mapping refresh`.

The full list: [runbook, Known limitations](runbook.md#known-limitations).

---

## Commands at a glance

The rows down to the mapping only read. A command that changes something shows what it would
change and asks first.

| When | Command |
|---|---|
| what to do next | `dfr` |
| state | `dfr status` (`--watch`, `--wait` until READY, `--verbose`) |
| would replication start, and why not | `dfr check` |
| logs | `dfr logs` (`-f` follows, `--errors`) |
| what was run on this host, and when | `dfr logs --activity` |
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
