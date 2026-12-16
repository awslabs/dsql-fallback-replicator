# Getting started with dsql-fallback-replicator

A step-by-step guide for first-time operators: preparation, the cut over day, day-to-day checks
and the rollback. Each step says **where** to run it, **what** to run, **what you should see**
and **what to do if it fails**. Follow the steps in order.

> [!IMPORTANT]
> This is an open-source project, not an AWS service, and it is not supported through AWS Support.
> It is provided as is under the Apache License 2.0. Before you use it in a production migration,
> review and test it in your own environment, including a rollback dry run
> (`dfr rollback --dry-run`), and work with your security and legal teams to meet your
> organization's security, regulatory and compliance requirements.

- The reference is [runbook.md](runbook.md). A mention such as "runbook, Database accounts"
  names the runbook section with the details. Korean version:
  [getting-started.ko.md](getting-started.ko.md).
- The tool has been validated end to end on AWS with Aurora MySQL and Aurora PostgreSQL clones
  (results in `bench/README.md`). Still, go through this guide once in a development
  environment, up to the rollback (part E), before production.

---

## Part A. Before you begin

### What it does

After an application has been cut over from Aurora to Aurora DSQL, the replicator keeps copying
DSQL's changes back to Aurora, so that the application can go back to Aurora with its data if
DSQL fails it.

```
application ──writes──▶ Aurora DSQL ──CDC stream──▶ Kinesis (dedicated)
                                                              │
                                                              ▼
            clone of the original Aurora ◀──applies── replicator (EC2)
```

- The replicator writes to a **copy-on-write clone** taken at the cut over, not to the original
  cluster. The original stays exactly as it was: a second way back.
- In the configuration, `source.*` is Aurora DSQL, the application's database after the cut over,
  where the changes come from. The Aurora you cut over from is `the original` on the screens,
  `SOURCE_CLUSTER` (RDS: `SOURCE_INSTANCE`) in the preparation's and the clone's scripts and
  `ORIGINAL` in the teardown's; with a clone, dfr only reads it and clones it.
- The replicator is one process on EC2, `run`, started by systemd. Its position and state live in
  a `_dfr_meta` schema in the target, committed with the data, so it can stop at any moment and
  resume without missing or repeating anything.
- Day to day you need few commands; `dfr --help` lists them, and `dfr admin --help` the others.
  The commands that only read change nothing (the host's activity log notes that they ran). Every
  command that changes something says so in its name, shows what it would change and asks you to
  type a word first; a script gives `--yes` instead.

| Command | What it does |
|---|---|
| `dfr` | only reads: says what to do next on this host, with the command |
| `dfr status` | only reads: answers "is it safe to roll back now?"; `--watch` follows it |
| `dfr check` | only reads: would replication start now, and what would stop it (init's checks too) |
| `dfr logs` | only reads: the service's log, a line per record (time, level, message, fields); `-f` follows it, `--errors` shows errors only, `-o json` the journal's raw records |
| `dfr shell target`, `dfr shell dsql` | reads by default (not enforced): SQL on the target or on DSQL, psql or mysql opened with read-only session settings, unless `--write` (they guard against mistakes; they are not a security boundary) |
| `dfr start`, `dfr stop` | changes: prepare the target if needed, check, then start replication (also at boot); stop it |
| `dfr rollback` | changes: the rollback; it checks, then asks before it changes anything (`--dry-run` only checks and plans) |

Use the `admin` commands only when `status` or the runbook tells you to.

### Three things to know

1. **Order matters.** The CDC stream captures only changes committed after it became `ACTIVE`,
   so create it days before the cut over. And the migration's own replication from Aurora to
   DSQL (its "forward CDC") must be finished and stopped before this replicator starts, or the
   two directions undo each other's changes. The replicator cannot see your migration tool, so
   you confirm it: `dfr start` asks whether the migration has finished (step 7). Do not stop the
   DSQL CDC stream: that is the one this replicator reads.
2. **The Kinesis retention is your downtime budget.** While the target or the replicator is
   down, changes wait in Kinesis. A stop longer than the retention (168 hours by default) loses
   the changes in between, and nothing alerts you when `run` stops (see "Limitations worth
   knowing").
3. **A rollback can lose the changes within the replication lag.** Every 10 seconds the
   replicator writes a canary row in DSQL and measures how long it takes to reach Aurora. That
   lag is what a rollback right now could lose (the RPO), which is why you stop the
   application's writes to DSQL and let the lag drop before you roll back.

### Prerequisites

| Item | Requirement |
|---|---|
| Original Aurora | Aurora PostgreSQL 15+ or Aurora MySQL 3.x+ (or RDS for PostgreSQL 15+ / MySQL 8.0.23+). On PostgreSQL every replicated table is in one database. Every replicated table has a primary key |
| Aurora DSQL | the cluster, admin access to it, fewer than 5 CDC streams (the limit per cluster); in the same account and Region as everything below |
| Replicator host | an EC2 instance (Amazon Linux 2023, 2 vCPUs or more, for example c7g.large) with an instance role, in a VPC that reaches the target. It must be a **Session Manager managed node**: the admin shell gets every script from it through Session Manager, and the clone's script writes the host's configuration that way. The clone uses the original cluster's security groups; when they do not let this host in on the database port, the clone's script gives the clone a group of its own (step 5). Outbound HTTPS to Kinesis, Secrets Manager, CloudWatch, Systems Manager and the DSQL API, and port 5432 to the DSQL endpoint (NAT or VPC endpoints). Outbound HTTPS to github.com and PyPI (or your mirror) for the installation. No access keys on the host |
| Admin shell | AWS CloudShell or your workstation, with a recent AWS CLI v2 that has the DSQL CDC commands (`aws dsql create-stream help` must work: older versions lack it), `base64 --decode` and `gunzip`, which unpack the scripts the host sends (CloudShell, macOS and Linux have both; BusyBox's `base64` does not take `--decode`; on Windows, use WSL or CloudShell), and credentials with the actions below. AWS CloudShell ends a session after about 20 to 30 minutes without keyboard or pointer activity, and Session Manager (the host's sessions) after its idle session timeout (20 minutes by default, set in Session Manager's preferences): during a long script, move the pointer in the window now and then, never type (a key may answer the script's question). A script cut off so continues from where it stopped when you run the same line again in the same Region. For a long command on the host, run it in tmux (`sudo dnf install -y tmux`); raising Session Manager's idle session timeout (up to 60 minutes) for the cut over day works too, but that preference covers every Session Manager session in the account and Region: ask whoever owns it, and set it back after |

The admin shell's credentials need these actions:

- `ssm:SendCommand`, `ssm:GetCommandInvocation` and `ssm:DescribeInstanceInformation` (`dfr-run`
  and the clone's host step);
- `ec2:DescribeSecurityGroups`, `ec2:DescribeNetworkInterfaces`, `ec2:CreateSecurityGroup`,
  `ec2:CreateTags` (the group's Name tag), `ec2:AuthorizeSecurityGroupIngress` and, for the
  teardown, `ec2:DeleteSecurityGroup`;
- `rds:RestoreDBClusterToPointInTime`, `rds:CreateDBInstance`, `rds:ModifyDBCluster`,
  `rds:AddTagsToResource`, `rds:DescribeDBClusters` and `rds:DescribeDBInstances` (an RDS target:
  `rds:RestoreDBInstanceToPointInTime` and `rds:ModifyDBInstance`);
- for MySQL, `rds:DescribeDBClusterParameterGroups`, `rds:DescribeDBClusterParameters`,
  `rds:CreateDBClusterParameterGroup`, `rds:ModifyDBClusterParameterGroup` and, for the teardown,
  `rds:DeleteDBClusterParameterGroup` (on RDS for MySQL, the same actions on a `DBParameterGroup`);
- `secretsmanager:CreateSecret`, `secretsmanager:TagResource` and `kms:DescribeKey`: RDS needs
  them from the caller to create the clone's managed secret (the preparation script also reads the
  Kinesis stream's key with `kms:DescribeKey`);
- for an original encrypted with a key of your own (a customer managed KMS key), `kms:CreateGrant`
  on that key, only through RDS (the condition `kms:ViaService` = `rds.<region>.amazonaws.com`)
  and for an AWS resource (`kms:GrantIsForAWSResource`): RDS asks the caller for it to restore
  the clone with the key;
- on the CDC role (`dfr-dsql-cdc*`): `iam:GetRole`, `iam:CreateRole`, `iam:UpdateAssumeRolePolicy`,
  `iam:GetRolePolicy` and `iam:PutRolePolicy`; on the host's instance role:
  `iam:GetRolePolicy` and `iam:PutRolePolicy`; for the teardown, `iam:ListRolePolicies`,
  `iam:ListAttachedRolePolicies`, `iam:DeleteRolePolicy` and `iam:DeleteRole` on the CDC role and
  `iam:DeleteRolePolicy` on the host's role;
- `iam:PassRole` with the condition `iam:PassedToService`: on the CDC role (`dfr-dsql-cdc*`) to
  `dsql.amazonaws.com` (the service its trust policy names), and, for an Aurora original whose
  writer has Enhanced Monitoring, on its monitoring role to `monitoring.rds.amazonaws.com` (the
  clone's instance gets the same role);
- on the Kinesis stream (its ARN): `kinesis:DescribeStreamSummary`, `kinesis:CreateStream`,
  `kinesis:UpdateMaxRecordSize`, `kinesis:IncreaseStreamRetentionPeriod` and
  `kinesis:StartStreamEncryption`; for the teardown, `kinesis:DeleteStream` and
  `kinesis:DescribeStream` (its wait);
- `dsql:CreateStream`, `dsql:GetStream`, `dsql:ListStreams` and `dsql:DeleteStream`;
- only for the CloudFormation form, on the setup stack (`dfr-setup-*`):
  `cloudformation:CreateChangeSet`, `cloudformation:DescribeChangeSet`,
  `cloudformation:ExecuteChangeSet` and `cloudformation:DescribeStacks` (what
  `aws cloudformation deploy` calls), and `cloudformation:DescribeStackEvents` (to read why a
  deployment failed); the teardown needs `cloudformation:DescribeStacks` (to look for a setup
  stack) and `cloudformation:DeleteStack`;
- for a teardown that deletes the clone (no rollback was made): `rds:ModifyDBCluster`,
  `rds:DeleteDBInstance`, `rds:DeleteDBCluster` and `rds:CreateDBClusterSnapshot` (the final
  snapshot; an RDS target: `rds:ModifyDBInstance`, `rds:DeleteDBInstance` and
  `rds:CreateDBSnapshot`).

With a database that exists now (`target.existing`), the access script and the AWS part of its
teardown need fewer: no `rds:Create*`, `rds:Modify*` or `rds:Delete*` on the database (they change
nothing on it) and nothing of the clone's. The access script needs `rds:DescribeDBClusters` and
`rds:DescribeDBInstances`, `secretsmanager:DescribeSecret` on the configured secrets,
`kms:DescribeKey`, `ec2:DescribeSecurityGroupRules`, and `ec2:AuthorizeSecurityGroupIngress` with
`ec2:CreateTags` (its one tagged rule) in the database's VPC; the teardown needs
`ec2:RevokeSecurityGroupIngress` for the rule the access script recorded. Besides those, the
`ssm:` and host-role actions above, and the preparation's and teardown's for the stream, the CDC
role and the host's policies. `dfr setup admin-policy --step access` prints the access script's.

Scope these permissions to the resources above; do not grant service-wide wildcards.
`dfr setup admin-policy` on the host prints them as one IAM policy for this deployment, every
resource named from its configuration: printed, never applied, for your IAM team (runbook, The
admin shell's policy).

### Where each command runs

| Mark | Machine | Shell |
|---|---|---|
| **[admin shell]** | AWS CloudShell or your workstation, with admin AWS credentials | bash in CloudShell; often zsh on a Mac |
| **[host]** | the replicator host (EC2), over Session Manager (or SSH) | bash. Session Manager starts `sh`: type `bash` first |

The tool's screens use the same marks: a command for the other machine follows its `[host]` or
`[admin shell]` tag. A section they cite (`(getting started, Create the clone)`) is on the host
too, once the replicator is installed: `dfr help 'Create the clone'` shows it from the guides
installed with it, and so does a runbook letter or a code (`dfr help m`, `dfr help no_clone`).

**A new admin shell.** The tools `dfr-fetch` and `dfr-run` live in `~/dfr-setup`, which belongs to
one machine, and in CloudShell to one Region: CloudShell keeps `$HOME` for each Region apart, and
deletes it after 120 days without a session there. A CloudShell VPC environment keeps nothing in
`$HOME`: never use one for dfr. On another PC, for a colleague, or in CloudShell in another
Region, run `dfr setup tools` on the host and paste the block it prints there: it writes the
tools and creates nothing. `dfr setup clone`, `dfr setup stream` and `dfr setup teardown` typed
on the host (and `dfr setup access` with `target.existing`) print a block that writes the tools
first, then runs the step (`./dfr-run clone` and the others), which gets the script, shows it and
asks. `dfr` alone and the host part's
done screen end with `More: on this host, dfr setup tools` when their step runs in the admin
shell: type it on the host, not in the admin shell.

**A rehearsal's commands.** On the host, `dfr --config NAME` before a command (the name first:
`dfr --config rehearsal status`) runs it with `/etc/dsql-fallback-replicator/NAME.yaml`, a
rehearsal's file next to the service's, which `dfr configure --rehearsal NAME` writes; its
screens print their commands that way. Every other command in this guide is the service's
(runbook, Rehearsal before the cut over).

Copying commands safely:

- Copy one block at a time. The blocks avoid heredocs, so extra spaces at the start of a pasted
  line do no harm. Every command the tool prints is on lines of its own, at most 76 columns
  wide: it pastes as it is.
- A command that asks for input (a password, a `Type ...` question, `psql` passwords)
  runs on its own line: pasted together with the next line, it takes that line as its input.
- In zsh, write `${VAR}` when a `:` follows a variable (`${A}:secret`): `$A:s...` is read as a
  zsh modifier and mangles the value.

### Your values

`dfr configure` (step 2) asks for these and finds the rest (the Region and account from the
host, the clone's endpoint from the original's, the CDC stream by its Kinesis stream). They are
the only values you type; every later command is printed with its values filled in. Have them
ready:

| Value | Example | Where it comes from |
|---|---|---|
| DSQL cluster id | `exampleclusterid0123456789` | the DSQL console, or `aws dsql list-clusters` |
| original cluster's writer endpoint | `app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com` | the RDS console (Connectivity), or `aws rds describe-db-clusters --query "DBClusters[].Endpoint"` |
| with `target.existing`: the database's writer endpoint and its account's secret | `app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com`, `arn:aws:secretsmanager:…:secret:dfr-run-…` | a cluster's writer endpoint or an RDS instance's endpoint, as above; the secret of a dedicated account its owner creates (`dfr setup sql` prints its statements; [Database accounts](runbook.md#database-accounts)), not the master user's |
| admin user secret | `arn:aws:secretsmanager:…:secret:rds!cluster-…` | the original cluster's **Master credentials ARN** (RDS console, Configuration). No secret? The runbook's [Database accounts](runbook.md#database-accounts) has the other ways |
| schemas to replicate | `app` | each DSQL schema (on MySQL, database) whose tables the target has |
| SNS topic (optional) | `arn:aws:sns:…:dfr-notices` | a topic for alerts: when it stops (or starts) being safe to roll back, and when replication stops; empty: nobody is told |

---

## Part B. Preparation (days before the cut over)

### Step 1. Install on the host [host]

```bash
sudo dnf install -y git
git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
```

The checkout is the default branch's newest commit; once the repository has release tags, the
runbook's [Upgrading the replicator](runbook.md#j-upgrading-the-replicator) says how to pin a
release (`git clone --branch vX.Y.Z`). Once it is cloned, install:

```bash
sudo sh ~/dfr/deploy/install.sh
```

`install.sh` installs python3.11 if missing, creates the service user `dfr`, installs the
replicator with its dependencies (each pinned to a version and a hash) into
`/opt/dsql-fallback-replicator`, and installs the `dfr` command, the systemd unit, and this guide,
its Korean version and the runbook in `/opt/dsql-fallback-replicator/docs` (`dfr --help` ends
with that directory). Last, it installs psql for `dfr shell target` (the `postgresql17`
package, or `postgresql16` where 17 is not available). For an Aurora MySQL target, add
`--with-mysql-client` to install the MariaDB client (`mariadb1011`) too; `--no-sql-clients`
installs neither. It starts nothing. `dfr` is how you run every command on the host: it runs
the replicator as `dfr`, with the service's configuration file, state directory and environment
file, and runs with sudo the commands that write root's files or drive systemd (`dfr configure`,
`dfr config set KEY=VALUE`, `dfr start`, `dfr stop`, `dfr teardown`) and `dfr logs`, which reads
the journal.

**Check:** it prints one line for each step that installs packages, then the verdict and the next
step:

```
installing the replicator and its dependencies (pip)
installing psql (dnf)
installed: dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)

next: write the configuration (getting started, Write the configuration):
    dfr configure
```

**If it fails:** a step that fails ends with `install.sh stopped at <step>: <why>; nothing was
started`, then `next:` with the fix, if there is one, and the command to run it again; a refusal
says what to run. A SQL client that dnf cannot install is only a warning, with the
`sudo dnf install` command to run later. `git clone` or `pip` cannot connect: the host needs
outbound HTTPS to github.com and PyPI (or your mirror); without it, install from a bundle
built elsewhere ([runbook (a)](runbook.md#a-infrastructure)). `dfr: command not found` later:
`/usr/local/bin` is not on your PATH; use `/usr/local/bin/dfr`.

### Step 2. Write the configuration [host]

```bash
dfr configure
```

It asks for the values above, one at a time, with defaults in brackets (Enter takes them): the
target engine, the Region and account (read from the host), the DSQL cluster id, the Kinesis
stream name (`dfr-cdc`), the original cluster's writer endpoint, the clone's name
(`<original>-fallback`), for PostgreSQL the database that holds the tables, where the target
password comes from, the schemas and the SNS topic. Then it shows the file it would write
(owner root, group dfr, mode 0640), one line per value, and asks you to type `yes`; only then it
writes `/etc/dsql-fallback-replicator/config.yaml`, never over a file that is there. It writes
nothing else: the AWS resources come in the next step, from the admin shell. `no` stops without
writing; any other answer (an empty line, `y`, a typo) is asked again, so that a slip does not
lose the answers:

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

- Its last lines are the admin shell's block of step 3, with the host's instance id and the
  Region filled in: keep the output.
- A block of two lines or more that the tool prints for you to copy stands between
  `-- copy from here: <n> lines` and `-- to here`, on the host and in the admin shell's scripts
  and tools alike: copy the lines between the two markers (a marker pasted by mistake does no
  harm). A command that asks (a word, a password, a pager, a SQL session) is the last line of
  its block, and what follows it is a block of its own under `then:`: paste one block at a
  time, answer, then paste the next. In a terminal the commands are bold, and `next:`, `then:`,
  the machine tags, the marks and the outcome (the first line's on the host, a script's
  `not done` or `not ready`) are in color (`NO_COLOR=1` or `TERM=dumb`, and `--no-color` for
  `dfr` on the host: none, and with `TERM=dumb` no line changes in place while it waits).
  Session Manager does not pass `NO_COLOR` on, so set it in each shell or give `--no-color`; on
  a light background, where bright bold is hard to read, turn off Terminal's "Use bright colors
  for bold text" (iTerm2: "Brighten bold text") or set `NO_COLOR=1`.
- If you chose the environment file for the password (answer 2), it asks for the password twice,
  without showing it, and writes it to the service's environment file with the configuration.
- For an Aurora MySQL target without the mysql client, a `·` note gives
  `sudo dnf install -y mariadb1011`, the client of `dfr shell target`
  (`install.sh --with-mysql-client` installs it).
- On a host where a configuration is installed already, it asks with the installed values as
  defaults, shows the answers that changed as changes to `config.d/90-local.yaml` (as
  dfr config set does) and writes them after `yes`; `config.yaml` stays as it is.
- On a host whose fallback was taken down, move `config.yaml` and `config.d` away first (Part F,
  4): `dfr configure` edits the earlier configuration otherwise.

What the file holds, and why there is nothing to create on either database:

- **DSQL:** the replicator connects as the `admin` role (`source.database_role: admin`). init
  creates its canary table (in schema `dfr`) itself.
- **Target:** one account for everything, the admin user, from its Secrets Manager secret. Use
  the original cluster's secret for now: the clone inherits the admin user. On the cut over day
  the clone gets a secret of its own (step 5) when the configured one is RDS-managed (`rds!…`, as
  the original's is): RDS rotates the original's secret, and with it only the original's
  password, every 7 days.
- `source.cdc_stream_id` is left out: init finds the CDC stream that delivers to the Kinesis
  stream (step 3 creates both).
- For dedicated least-privilege accounts instead, see the runbook's
  [Database accounts](runbook.md#database-accounts) (`dfr setup sql` prints them).
- Every other setting has a default: `dfr configure --example` prints them all with
  explanations. To change a value later, do not edit the file: `dfr config set KEY=VALUE`
  (`KEY+=ITEM` and `KEY-=ITEM` for a list's items, `KEY=` to take your change out). It shows the
  change and asks, then prints the command that undoes it; `dfr config KEY` shows the value and
  which file sets it (runbook, Configuration files (config.d)).

**With a database that exists now** (`target.existing`,
[runbook, Using an existing database](runbook.md#using-an-existing-database)): configure first
asks `Where does the replicator write?`. Answer 2 (a database that exists now, used as it is, no
clone), or give its writer endpoint up front:
`dfr configure --target-host app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com`.
Then it asks no clone's name. It asks `Does <id> hold what DSQL held at the cut over?` (1, no:
the first load copies every table from DSQL; 2, yes: replication starts at the time of the cut
over, which it asks for), and which account the replicator uses on the database: on a database
others use, a dedicated account is better (`dfr setup sql` prints its grants). It writes
`target.existing` and `target.host`, not `target.clone_of`:

```
$ dfr configure --target-host app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
Answers in [brackets] are the defaults: press Enter to take them.
…
· the target: app, a database that exists now (--target-host; no clone)
Does app hold what DSQL held at the cut over?
  1) no: the first load copies every table from DSQL (snapshot)
  2) yes, unchanged since the cut over (the original itself, for example):
     replication starts at that time (declared)
Type 1 or 2 [1]: 1
…
  target.host
    app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com
  target.existing                app
…
  baseline.mode                  snapshot
…
```

**Check:** `✓ configuration written:` with the file, and `dfr config` (it only reads) says
`config OK`.

**If it fails:** `config invalid:` and each problem with the setting it names and what to do;
nothing was written. `permission denied` on the configuration: the file must be root:dfr 0640,
and the command must run through `dfr`. `configure cannot write yet: config.d holds values dfr
wrote before` (exit 2, before any question, nothing written): move the files it names aside with
the commands it prints (your own files in `config.d` stay, and the preview lists them), then run
`dfr configure` again. If `config.yaml` was moved or deleted by mistake on a host that still
runs its fallback, put it back instead: its `config.d` goes with it.

```
error: configure cannot write yet: config.d holds values dfr wrote before
  why: this file applies over a new config.yaml:
       50-clone.yaml (written by dfr setup clone on 2026-11-20 05:02 UTC)
         sets target.host and baseline.cutover_at

  next: move that file aside, then configure again:
  -- copy from here: 4 lines -----------------------------------------------
    D=/etc/dsql-fallback-replicator/set-aside-$(date -u +%Y%m%d-%H%M)
    sudo mkdir "$D"
    sudo mv /etc/dsql-fallback-replicator/config.d/50-clone.yaml "$D"/
    dfr configure
  -- to here ---------------------------------------------------------------
  next: or, if /etc/dsql-fallback-replicator/config.yaml was moved or
        deleted by mistake, put it back: config.d goes with it
```

### Step 3. Create the AWS resources [admin shell]

The preparation script that `dfr setup` prints needs admin AWS permissions, which the host does
not have (on purpose), so it runs in the admin shell. It prepares the AWS side only (the streams,
the roles and policies); the clone comes on the cut over day (step 5). The admin shell gets the
script from the host itself: this block runs `dfr setup` on the host through Session Manager and
saves what it prints as `dfr-prepare.sh` (it already names the host's instance role, read there),
writes `~/dfr-setup/dfr-fetch` and `~/dfr-setup/dfr-run` from it, then runs it with
`./dfr-run prepare --local`. `dfr configure` printed it at its end with the instance id and the
Region filled in; copy it from there (`dfr setup` typed on the host prints it too, in place of
the script), not from this guide, which may be newer than the host.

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

The block stops at its first failure and runs only a script that came whole. If Session Manager
refuses the command (an expired token, for example), you see that error and
`nothing ran: no whole script came from the host`, nothing else. The second
`get-command-invocation` prints nothing when `dfr setup` succeeded, and its error otherwise (for
example a configuration error: fix it on the host and paste the block again). The host sends the
script packed (`--packed`: gzip, then base64, which the block unpacks with `base64 --decode` and
`gunzip`), so Session Manager's 24,000 characters no longer bound its length; a shell without
gunzip says `gunzip is missing: install gzip` first. The script came whole when it unpacks
without an error and its last line ends in `dfr-end`; otherwise (empty after an error, cut short
or damaged) nothing is saved, nothing runs, and the block prints the same line. The `nothing ran:`
line with no error above it: the host did not finish in time (its SSM agent did not answer within
about 100 seconds, for example), its output was cut short, or this shell cannot unpack it (check
`command -v gunzip` and `base64 --decode < /dev/null`); paste the block again once that is fixed.
`./dfr-fetch` and `./dfr-run`, which come with it, say which: while they wait for the host a
terminal shows `◌ asking i-0abc1234def567890 for dfr-clone.sh, up to 1m 40s`, and a script that
did not come names the host's state (the table below). Pasted on the replicator host by mistake,
the block runs nothing there: it says `this is the replicator host: paste the block in the admin
shell`, then `nothing ran:`. An AWS CLI without `aws dsql create-stream` (older than the DSQL CDC
commands), or no AWS CLI, is said before the host is asked: `this shell has no aws dsql
create-stream:` and `install or update the AWS CLI v2, then paste the block again`, then `nothing
ran:` (the block asks the CLI with `--generate-cli-skeleton`, which sends no request and needs no
credentials). The stream's and
the teardown's blocks ask it too; the clone's calls no `aws dsql`.
A host older than this guide answers `error: unrecognized arguments: --packed`: copy the block
from the host's own output, or upgrade the host
([runbook (j)](runbook.md#j-upgrading-the-replicator)). The block's last `if` writes `dfr-fetch`
and `dfr-run`, which get and run every later script, and nothing else; then `dfr-run` shows the
script's first lines, the values it will use and what it creates, and asks, each part one blank
line apart, the first apart from the pasted block:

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

Each `NAME=value` line pastes as it is in front of `./dfr-run`, to run it with another value: a
value with a space or a character the shell reads is in single quotes. In a terminal the values'
heading is bold and each value shows whose it is: the script's cyan, one you set (`(set by you)`)
yellow, and red a `<placeholder>` still to fill. An empty value whose note above it in the
script says what empty means (`CDC_ROLE=''`, `DELETE_FAILED=''`, a teardown's `CDC_STREAM=''`
before the clone) is the script's, cyan.

The admin shell runs, with its admin permissions, scripts that the replicator host generates:
whoever controls root on the host controls what those scripts do. To read a script before it runs,
get it without running it, read it, then run that copy: `cd ~/dfr-setup && ./dfr-fetch clone`, read
`~/dfr-setup/dfr-clone.sh`, then `cd ~/dfr-setup && ./dfr-run clone --local` (the same for `stream`
and `teardown`). The bootstrap block's last `if` runs `dfr-prepare.sh` at once (to write
`dfr-fetch` and `dfr-run`): to read that one first, paste the block only up to its first `fi`,
read `~/dfr-setup/dfr-prepare.sh`, then paste the rest of the block (from `if grep`).

To read the whole script first, press Enter at the question: nothing runs, and it names the
copy it fetched and the command that runs it. Read `~/dfr-setup/dfr-prepare.sh`, then
`cd ~/dfr-setup && ./dfr-run prepare --local`. After `yes` it runs in `~/dfr-setup` (it writes
its policy files there), keeps its output in `prepare.log` and its exit status, prints one line
per step (`VERBOSE=yes` on the run line also shows each AWS call), and creates or updates what
follows:

| Step | Creates |
|---|---|
| first | `~/dfr-setup/dfr-fetch` and `~/dfr-setup/dfr-run` again, before any AWS call |
| 1 | the Kinesis stream: on-demand, records up to 10 MiB, 168 hours of retention, encrypted |
| 2 | the IAM role DSQL uses to write to it (`dfr-dsql-cdc-<h8>`, or the role the stream's existing CDC stream uses) |
| 3 | the CDC stream, then waits up to 10 minutes until it is `ACTIVE`; it retries for up to three minutes while IAM passes the role on to DSQL |
| 4 | the host's base policy, least privilege, `dsql-fallback-replicator-<h8>` on its instance role: Kinesis, DSQL, CloudWatch metrics (`kms:Decrypt` for a customer managed key) |
| 5 (MySQL) | the clone's cluster parameter group `dfr-<h8>`: the original's own settings, without its binlog and GTID ones, then binlog off and larger packets |
| (end) | no clone: on the cut over day the clone's script creates it (step 5) |

`<h8>` is taken from the Kinesis stream's ARN, so that each deployment has names of its own.
Where an earlier version made `dfr-dsql-cdc`, `dsql-fallback-replicator` or `dfr-fallback-target`,
the script keeps using them.

**Check:** a `✓` line for each numbered step, and the last lines:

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

It prints `preparation done` only when every step is done. Keep the CDC stream `ACTIVE` until
the cut over: every change from then on is in it.

**If it fails:** it exits non-zero, and its last lines say what to do, the command that runs it
again and where it stopped, here with this shell's AWS credentials expired:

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

Do what the `next:` line says and run it again (it gets the script again, shows it and asks);
it is safe to run again. `next: fill in REPLICATOR_ROLE on the run line`: its run line has
`REPLICATOR_ROLE='<replicator-instance-role>'` in front of `./dfr-run`; put the instance role's
name between the quotes (`cd ~/dfr-setup && REPLICATOR_ROLE='<role>' ./dfr-run prepare`). Run as
it is, it stops at the same place again. `✗ could not ask AWS about
<name>`: AWS did not answer (expired credentials, `AccessDenied`, throttling), and its answer is
under it. `the CDC stream <id> is still CREATING after <time>: nothing failed`: run it again, it
waits again. Ctrl-C stops it at any step, and its last lines then say `stopped (Ctrl-C)` and
where; during a wait it is safe, and running it again continues from there. `aws: error: argument operation: Invalid
choice` on `dsql` (a script run with `./dfr-run` in a shell whose block did not ask it): update
the AWS CLI. `AccessDenied` on `create-stream`: the admin shell needs
`dsql:CreateStream`, and `iam:PassRole` on the CDC role. `next: set this shell's clock right (it
reads 09:41 UTC), then run it again`: AWS refused the calls because this shell's clock is off by
more than 5 minutes (`Signature expired` or `Signature not yet current` in its answer); the table
below says how to set it. Each run adds its output to `prepare.log` (`clone.log`, ...), after a
line that names the run and its time (`# ./dfr-run prepare, 2026-12-11 09:41 UTC`).

What the block, and later `./dfr-run` or `./dfr-fetch`, can print in place of a script:

| You see | Meaning and action |
|---|---|
| `nothing ran: no whole script came from the host` (from `./dfr-run` or `./dfr-fetch`: `<name> came incomplete: nothing saved`), with no error above it | the host's output was cut short, or (the block) the host did not finish in time or this shell cannot unpack it (check `command -v gunzip` and `base64 --decode < /dev/null`). Paste the block, or run the command, again once that is fixed (`./dfr-run`: `next: run it again:`) |
| `<name> came incomplete: nothing saved; the host's error is above` (from `./dfr-run` or `./dfr-fetch`) | the host refused (for example a configuration error): fix it on the host as its error's own `next:` says, then run the command again. Run again before that, it fails the same way, so no `run it again` follows |
| `no answer from i-… in 1m 40s: its SSM agent is not online,` and `or the host is stopped (Session Manager: Pending): nothing saved` (from `./dfr-fetch` or `./dfr-run`) | the host did not take the command: start the host, or bring its SSM agent back (`aws ssm describe-instance-information` lists the online hosts), then run it again (`next: run it again once the host answers:`). `Delayed` and `Undeliverable` read the same |
| `i-… did not finish dfr-clone.sh in 1m 40s` and `(Session Manager: InProgress): nothing saved` | the host is busy or slow: nothing is wrong with the script; run it again in a minute (`next: run it again once it finishes:`) |
| `AWS refused the call (this shell's clock is off): nothing was fetched` (from `./dfr-fetch` or `./dfr-run`), or `next: set this shell's clock right (it reads 09:41 UTC), then run it again` (AWS's answer above it: `Signature expired` or `Signature not yet current`) | this shell's clock is more than 5 minutes off, and AWS refuses every call it signs. Compare `date -u` with the real time, set the clock (WSL2: `sudo hwclock -s`; macOS: `sudo sntp -sS time.apple.com`; Linux: `sudo chronyc makestep`, or `sudo timedatectl set-ntp true`), then run it again: it continues from there |
| `this is the replicator host: paste the block in the admin shell`, then `nothing ran:` | the block was pasted on the replicator host: paste it in the admin shell (AWS CloudShell, or a PC with AWS credentials); nothing ran on the host |
| `this shell has no aws dsql create-stream:` and `install or update the AWS CLI v2, then paste the block again`, then `nothing ran:` | the AWS CLI in this shell is older than the DSQL CDC commands, which the preparation, the stream and the teardown call, or there is none: install or update the AWS CLI v2 (the AWS CLI User Guide's "Installing or updating to the latest version"; `aws --version` names the one you have), then paste the block again. Nothing was asked of the host and nothing ran |
| `gunzip is missing: install gzip` (from `dfr-fetch`: `dfr-fetch needs base64 --decode and gunzip, which this shell lacks`) | this shell cannot unpack the scripts: install gzip in it (BusyBox's `base64` does not take `--decode`: use CloudShell or another shell), then paste the block, or run the command, again |
| `error: unrecognized arguments: --packed` (or `invalid choice: 'tools'`), then `nothing ran:` | the host is older than this block: copy the block from the host's own `dfr configure` or `dfr` output, or upgrade the host ([runbook (j)](runbook.md#j-upgrading-the-replicator)). Its `next: see its options` line does not apply |
| `the host has no form <form>: nothing saved` (from `./dfr-fetch` or `./dfr-run`, after the host's `invalid choice: '<form>'`), or `the host's form <form> is not a script for the admin shell` | the form is mistyped, or the host is older than it (or it is not for the admin shell): run one of the forms under `next:`; for a form of a newer version, upgrade the host first ([runbook (j)](runbook.md#j-upgrading-the-replicator)). The host's `next: see its options` line above it does not apply |
| `error: the <form> script is N bytes, too long to come unpacked through Session Manager` | this admin shell's tools, or the block pasted, are older than the host: paste the block it prints, which writes the host's tools. For the clone, a new CDC stream or a teardown, then run the command under `then:`; for the preparation it prints the bootstrap block, which runs the preparation itself, and for an old tools-only block the tools-only block alone. Do not run a copy fetched before: older tools offer `./dfr-run <form> --local` under it |

With CloudFormation instead of the script, `dfr setup cloudformation` prints a template: its
header has the deploy command and its `CreateCdcStream` output the command that creates the CDC
stream ([runbook (a)](runbook.md#a-infrastructure)). The template names its resources after the
deployment (`<h8>`), so it is not compatible with a stack deployed with an earlier version's
template: an update would replace the CDC role the existing CDC stream writes with. Keep such a
stack as it is, or take the fallback down (Part F) and prepare again.

> [!IMPORTANT]
> The clone becomes your production database after a rollback. Compare the clone's settings
> with the original's now (`time_zone`, `character_set_server`, `sql_mode`, ...).
> - MySQL: the script's step 5 copied the original's own settings into `dfr-<h8>`, except its
>   binlog and GTID ones (they are for the migration). Check its list:
>   `aws rds describe-db-cluster-parameters --db-cluster-parameter-group-name dfr-<h8> --source user`.
>   Leave its `binlog_format`, `max_allowed_packet` and `log_bin_trust_function_creators` as they are.
> - PostgreSQL: nothing to do, the clone keeps the original's cluster parameter group (a
>   copy-on-write clone inherits it). Its `rds.logical_replication` (for the forward CDC) comes
>   along on; init names a replication slot the original had.
> - Both: the clone's instance takes the original writer's instance class and settings (its
>   parameter group, certificate authority, monitoring).

> [!WARNING]
> Not on preparation day: stopping the migration's forward CDC, `./dfr-run clone`, `dfr start`.
> `dfr start` asks whether the migration finished: on a preparation day the answer is no.
> Until the clone's script has run there is no target, and none of these reads a credential:
> `dfr start`, `dfr check` and `dfr status` say "not yet" and name that script (`dfr verify` and
> `dfr shell target` say `no clone yet`). While the AWS preparation is not done, they name it
> first, as `dfr` does.

A rehearsal with a second clone while the forward CDC still runs tests all of part C with real
changes ([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).
Skip it if no forward CDC runs.

### Step 3b. Grant access to an existing database [admin shell]

Only with `target.existing` (the replicator writes into a database that exists now, not a clone:
[runbook, Using an existing database](runbook.md#using-an-existing-database)); skip it otherwise.
Then there is no clone to make in step 5: the access script gives the host its access to the
database instead. It changes none of the database's settings: it writes the host's target policy
and access record. In detail: for a secret or IAM it writes the host's
target policy (the database's secrets and their customer managed KMS keys, or `rds-db:connect`),
adds one ingress rule, tagged, only when you name one of the database's own security groups with
`INGRESS_GROUP=`, and records the access on the host. It never deletes, stops or modifies the
database, never attaches a security group to it and never adds an address range. Run it after
step 3, in the admin shell: `cd ~/dfr-setup && ./dfr-run access`. It shows its values and asks
before it changes anything.

When the host cannot reach the database's port, the script ends with what it needs: the same line
with `INGRESS_GROUP=<security-group-id>` in front of `./dfr-run access` (it names the group when
exactly one of the database's groups serves only that database):

```
  · the replicator host does not reach app on port 3306 yet
…
access not done; 1 item needs you:
  1. the replicator host does not reach
     app.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com:3306
     → to let it in on one of app's groups (one rule, tcp 3306 from the
       host's own sg-0ccc3333dddd4444e, tagged dfr:ingress-of), run this
       script with it:
    cd ~/dfr-setup && INGRESS_GROUP=sg-0aaa1111bbbb2222c ./dfr-run access
```

A group that other databases use too needs `SHARED_GROUP=yes` as well, and the master user's
secret needs `MASTER_SECRET=yes` (a dedicated account is better: `dfr setup sql` prints its
grants). With the group named, it adds the rule and ends ready:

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

Until the access is granted, `dfr check`, `dfr status` and `dfr` say "not yet" and name
`./dfr-run access`. Run it again after a change of `target.port` or the credentials.

**Days ahead [host]: `dfr check`.** Once the access is ready, run `dfr check` on the host, days
before the cut over, not on the day: it only reads, and lists what the database's owner must
change before the first init (an account's grants, a trigger, a foreign key of a table outside
the replication, rows the first load would replace). Give that list to the owner; run
`dfr check` again once they are done.

---

## Part C. Cut over day

Keep this order: 4 stop the writes and the forward CDC → 5 clone → 6 application to DSQL → 7
start replication → 8 READY.
With a database that exists now (`target.existing`): 4 → 6 → 7 → 8; Step 5 does not apply, and
Step 4 still does.

> [!WARNING]
> With `target.existing` too, nothing may replicate from the database into DSQL when replication
> starts: stop the application's writes and the migration's replication first (step 4).

### Step 4. Stop the old writes and the forward CDC

1. Stop the application's writes to the original Aurora cluster.
2. Wait until the migration tool has applied every remaining change to DSQL, then stop its
   replication (its CDC task). This is what you confirm when `dfr start` asks in step 7.

> [!WARNING]
> Do not go on while the migration's replication still runs: the two directions would undo each
> other's changes, and nothing would tell you.

### Step 5. Create the clone [admin shell]

If the host was upgraded since step 3, run `dfr` on the host first: when this admin shell's tools
are older than the host's, it gives the block that writes them again
(`the tools in ~/dfr-setup are older than this host's: write them again`) before this step. In
the admin shell, in the directory of step 3:

```bash
cd ~/dfr-setup && ./dfr-run clone
```

`dfr-run` gets the clone's script from the host (`dfr setup clone`, through Session Manager); in
a terminal, `◌ asking i-0abc1234def567890 for dfr-clone.sh, up to 1m 40s` shows while it waits. A
script that did not come whole, or did not unpack, is not saved, and nothing runs
(`dfr-clone.sh came incomplete: nothing saved`, or `no answer from i-… in 1m 40s` when the host
did not take the command). When no earlier copy is here, its `next:` says when to run it again
(`next: run it again once the host answers:`, `… once it finishes:` for a host still at it, `next:
run it again:` for a script cut short), and none follows the host's own error, which says what to
fix; the table under step 3's **If it fails** says what each means, and what an error above it,
or none, means. Otherwise it shows the script's first
lines, the values the run will use (`(set by you)` after one you gave on the run line; here the
host's two security groups, in quotes) and what it creates, and asks:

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

To read the whole script first, press Enter (nothing runs, and it names the copy and the
command that runs it), read `~/dfr-setup/dfr-clone.sh`, then
`cd ~/dfr-setup && ./dfr-run clone --local`. After `yes`, `dfr-run` keeps the script's exit status
and adds its output to `clone.log` (each run after a line with its time), as it says before the
script runs. The script only reads the original
cluster, and prints one line per step:

1. it checks that the host is online in Session Manager, then **pins `cutover_at`** (`run` starts
   reading the CDC stream 5 minutes before it): the first run writes the time it started to a file
   next to the script, before it creates anything, and every run again uses that file. So
   running it again after a failure, minutes or hours later, keeps the time from before the
   application's first write to DSQL. From this line on the application may write to DSQL (the
   line says so, and that running it again keeps the time);
2. it creates the clone and one instance with the original's subnet group, security groups,
   writer instance class and writer settings, tags the clone as the original's fallback and
   turns on its deletion protection: 10–20 minutes. In a terminal one line shows the state and
   the time waited, every second (`◌ <clone>-1: creating, 4m 10s`), and the step's `✓` says
   how long it took. From two minutes on it says how far it is, every two minutes; the first
   time also that it is safe to stop (Ctrl-C), as running it again continues from there (`clone.log`
   keeps these lines only). The application may move to DSQL (step 6) meanwhile. The clone's
   instance costs from now on;
3. if a configured secret is RDS-managed (`rds!…`, as the original's is), it gives the clone its
   own admin user secret (RDS manages it) in its place: a dedicated account's secret stays as it
   is. For a secret or IAM it writes the host's target policy `dsql-fallback-replicator-target-<h8>`;
4. it asks the host whether it reaches the clone's database port (Session Manager). Only when the
   host answers that it cannot (the original's security groups do not let it in), it creates the
   security group `dfr-fallback-db-<clone>`, which lets the host's own security groups in on that
   port only, adds it to **the clone only**, and asks again. A host group that other instances
   use too is left out, so that they do not get in. The original cluster and its groups stay as
   they are. With no answer from the host it changes no security group;
5. it **writes the host's configuration** through Session Manager, as dfr config set does: the
   clone's endpoint, its own secret if step 3 made one, `baseline.start` and
   `baseline.cutover_at`, in `config.d/50-clone.yaml`. Your `config.yaml` is not changed.

It is safe to run again: after a failure, fix the cause and run it again.

**Check:** the step before the last lines names what was written to the host:

```
  ✓ written to the host's config.d/50-clone.yaml: target.host,
    target.credentials.secret_arn, baseline.start, baseline.cutover_at

next: [host] start replication (getting started, Start replication):
    dfr start

clone ready: app-fallback
```

It prints `clone ready` only when every step is done. When something is left to you (the reach
check when Session Manager gave no answer, or the host's configuration on a host that did not
answer), it ends with `clone created; 1 item needs you:` and each item with its command and the
machine it runs on, and exits non-zero.

- `cutover_at` must be before the application's first write to DSQL. Earlier is safe (a little
  more is read again). If the application wrote to DSQL before the script's first run, run it
  again with an earlier time; it replaces the pin and the host's `cutover_at`:
  `cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`.
- Run from another directory (no pin file) after the clone exists, it takes 15 minutes before the
  clone's creation (on RDS the restore time, if that is earlier), and says so. It refuses a pin
  older than three quarters of the stream's retention (from a rehearsal or an earlier day), and
  prints the two ways on: first its run line, which keeps the time with `CUTOVER_AT=`, then one
  that deletes the pin and runs it again.

**If it fails:** it exits non-zero, and its last lines say what to do, the command that runs it
again and where it stopped, here with this shell's AWS credentials expired:

```
  ✓ the replicator host i-0abc1234def567890 is online in Session Manager
  ✗ could not ask AWS about app-fallback (this step changed nothing):
    An error occurred (ExpiredTokenException) when calling the
    DescribeDBClusters operation: The security token included in the request
    is expired

next: renew this shell's AWS credentials, then run it again
(it continues from there):
    cd ~/dfr-setup && ./dfr-run clone

clone not ready: stopped before anything was created
```

Do what the `next:` line says and run it again: it continues from there, with the same
`cutover_at`. The verdict says where it stopped, and no more: each `✓` step above it is done.
`next: fill in SOURCE_CLUSTER on the run line`: the configuration has no
`target.clone_of`; put the original cluster's identifier between the quotes of the run line
(`cd ~/dfr-setup && SOURCE_CLUSTER='<original-cluster>' ./dfr-run clone`). `is still creating
after <time>: nothing failed`: a wait ran out; run it again to go on waiting. `✗ could not ask
AWS about <name>`: AWS did not answer (expired credentials, `AccessDenied`), and its answer is
under it. `next: set this shell's clock right (it reads 09:41 UTC)`: this shell's clock is off by
more than 5 minutes (the table under step 3's **If it fails**). For an RDS target the script
checks `RESTORE_TIME` before any AWS call: `RESTORE_TIME: '…' is not a UTC time such as
2026-12-03T04:59:00Z`, or `… is in the future: RDS restores only to a time that has passed`,
then `next: fix RESTORE_TIME on the run line, then run it again` with the run line that keeps
the value given (`cd ~/dfr-setup && RESTORE_TIME='…' ./dfr-run clone`): correct it there.
`RESTORE_TIME … is after …, the latest time RDS can restore <instance> to`: RDS cannot restore
that far yet (its latest restorable time is a few minutes behind its clock); nothing was
restored. Wait a few minutes and run the same line again, or give an earlier `RESTORE_TIME`.

**Later, on the host:** `this host may not read the target's secret` (from
`dfr check`, `dfr start`, `dfr status` or any command that reads the secret) means the host's
role lacks the clone's secret. The clone's script writes that permission: run it again
(`cd ~/dfr-setup && ./dfr-run clone`; it is safe to run again). `--verbose` shows AWS's whole
answer. While the clone's script runs (it waits for the clone to be available), `dfr` on the host still
says `no clone yet`, with `the clone's script was fetched at 05:48 UTC (12m ago) and may still
run; let it end, or if it stopped, run it again in the same admin shell (getting started, Create
the clone)` for an hour after the fetch: the admin shell's tab is where it runs, and it is safe
to run it again there.

### Step 6. Move the application to DSQL

As planned. Its writes collect in the CDC stream; `run` applies them from step 7.

If the application can wait a few minutes, run step 7 first: with nothing written yet, init's
row counts match exactly.

### Step 7. Start replication [host]

```bash
dfr start
```

One command does the whole start, after one question. On a target that is not prepared yet it
shows what init would change (in DSQL, the canary table; on the target, `_dfr_meta`, the records
and, on MySQL, the triggers of replicated tables it saves and drops, which a rollback creates
again), asks whether the migration has finished, and after `yes` prepares the target (init),
checks as `run` would, converts a 30-second sample of the CDC records without writing them, and
starts `run` (also at boot). Anything other than the word stops it, and nothing changes. Scripts
give `dfr start --confirm-migration-complete --yes` instead of the question.

With a database that exists now (`target.existing`) the question asks for the database's name, as
`target.existing` holds it, instead of `yes` (any other word changes nothing), and the first init
also checks:
- replicated tables that hold rows (with `baseline.mode: snapshot`): the first load replaces them
  with DSQL's;
- tables outside the replication with foreign keys to replicated ones;
- on MySQL, saved triggers whose definer is another account.

The first two stop it until `--accept-target-rows` accepts them. Scripts give
`dfr start --confirm-migration-complete --confirm-target app --yes`, with the database's name.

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

To see first what would stop the start, without changing anything: `dfr check`. It runs init's
checks and the start's judgement, and lists what init would change.

**How to read a screen.** Every screen of the tool has the same shape: the verdict on the first
line; then the items that need you, each with what to do after `→` and its commands on lines of
their own; then, after a blank line, `next:` with the commands of the next step. The marks: `✓`
passed, `!` needs a look (change it, or accept it on purpose), `✗` blocks, `·` a note. A screen
shows only what to do; `--verbose` shows everything (the checks that passed, what was found), and
`--json` all of it for scripts.

- `5m before cutover_at`: a shard with no checkpoint starts reading 5 minutes before
  `baseline.cutover_at`. `cutover_at` comes from the admin shell's clock, and a clock up to 5
  minutes fast still passes AWS's request signing (SigV4), so without the margin `run` would skip
  the application's first writes. What it reads again before the cut over is the tail the clone
  already holds, written again with the same values (last writer wins), so starting earlier is
  safe. The stored `cutover_at` stays as it is, and a position given with
  `admin checkpoint reset --to` is used exactly as given.
- `start replication before <time>` (`dfr check` and `dfr` say it once the target is prepared):
  after that time records from the cut over can have expired from Kinesis, and `run` refuses to
  start. It counts from where `run` reads, 5 minutes before `cutover_at`: the Kinesis retention
  after it, less a minute.
- `dfr check --verbose` shows what init finds: the target with its writer instance (`made by dfr
  setup clone`) and the original it is a clone of, the CDC stream it found by the Kinesis stream,
  the tables, and where `run` reads from (`reads from    5m before cutover_at …`). The target
  must be **the clone**. The first init records the target's identity; later inits, `run` and
  the rollback refuse a target that is another cluster.
- Table warnings (a target column narrower than DSQL's somewhere: a shorter `TEXT`, `int` for
  `int8`, an `ENUM`) are shown with `--verbose`, marked `·`: values that do not fit become dead
  letters. A GENERATED column of the target is not written: the target computes it.
- The mapping line (`--verbose`) ends with `N excluded`: it must match what you meant to leave
  out (below).

**If it fails:** `not started:` and the items that block it, each `✗` with what to do and its
command. When init fails after the word, its checks failed before it wrote anything:

```
not started: init failed: 1 item blocks it; nothing was written
  ✗ baseline  3 of 45 tables differ, each by a few rows more in DSQL: likely
              the application's writes since the cut over (cutover_at
              2026-12-03 04:59 UTC). Counts do not show updated rows: the
              first verification compares every row [baseline_mismatch]
              → accept the counts (verification compares every row later):
    dfr start --accept-row-count-mismatch
```

When the sample finds records that do not convert, it asks a second time, for `force` (without a
terminal it stops, exit 1):

```
start: init passed, but the 30s sample found records that do not convert
  ✗ conversion  37 records did not convert in app.orders (bad_value 37)
                [conversion_failed]
                → fix the mapping or the policy (policy.lossy,
                  policy.fractional_seconds, policy.zero_date), then start
                  again; --verbose shows each record's error

Type force to start although 37 records do not convert (run sets them aside
as dead letters), or press Enter to stop:
```

| You see | Meaning and action |
|---|---|
| `not yet: the host's access to the target is not done` | with `target.existing`: the access script has not granted the host's access to the database yet. In the admin shell, `cd ~/dfr-setup && ./dfr-run access` (Step 3b), then `dfr start` again |
| `✗ baseline  N of M tables differ, each by a few rows more in DSQL` (`baseline_mismatch`) | the application's writes since the `cutover_at` the line shows (`--verbose`: `(+412)` means DSQL has 412 rows more). Counts do not show updated rows. Run the command under it (`dfr start --accept-row-count-mismatch`), which asks once more; the first verification compares those tables row by row |
| `✗ baseline  N of M tables differ, and not only by a few rows more in DSQL` (`baseline_mismatch`) | a negative or large difference: the clone was probably taken before step 4 ended. Create it again after the drain, then `dfr start` again |
| `✗ mapping ... target table ... does not exist` | DSQL has a table the target lacks. Create it on the target, or leave it out: `dfr config set mapping.exclude_tables+=<schema.table>`, or its whole schema out of `mapping.include_schemas`. Or `dfr start --exclude-unsupported-tables`: init records the tables, `run` leaves them out, and `dfr status --tables` shows them as excluded at init. Later inits keep them out until the table can be replicated |
| `! mapping ...` for a DSQL column the target lacks | add the column on the target and refresh the mapping, or leave it out: the item has both commands |
| `✗ start  the baseline is declared (a clone) but run would read from the trim horizon` | the host's configuration has no `cutover_at` with `start: at-timestamp`: the clone's script did not write it. Its output says why; run the commands under the item (`cd ~/dfr-setup && ./dfr-run clone` in the admin shell, then `dfr start` again) |
| `✗ start  no shard was read yet and records older than the retention period may be gone` | more than the Kinesis retention has passed since `cutover_at` (a pin from another day): the changes since the cut over are no longer all in Kinesis. If the clone already holds every change up to a later time you know, set `baseline.cutover_at` to it; otherwise run the commands under the item, which read what Kinesis holds, start `run` and reload every table from DSQL (`dfr admin resync --all`) |
| `! baseline  cutover_at … is later than this host's clock` (`cutover_ahead`) | the cut over time is more than 5 minutes ahead of this host's clock: `run` would skip what is written before it. Set the time the clone was made, as dfr shows a time and in quotes: `dfr config set baseline.cutover_at='<cut over time>'` (for example `2026-12-03 04:59 UTC`), then check again. `init --strict` fails it |
| `! baseline  cutover_at … is before the Kinesis stream was created` (`cutover_before_stream`) | no record holds the changes between the two. If the time is wrong, set the time the clone was made (`dfr config set baseline.cutover_at='<cut over time>'`); for a clone that old, load every table again once `run` is going (`dfr admin resync --all`) |
| `nothing changed: yes was not typed` | the migration's question was not answered `yes`: finish step 4 first, then `dfr start` again |
| `✗ migration  not confirmed complete` (`migration_not_confirmed`; `dfr init` and `dfr check`) | the migration was not confirmed finished: finish step 4 first, then `dfr start`, which asks |
| `✗ conversion  N records did not convert` (`conversion_failed`) | the 30-second sample found records the mapping or the policy cannot convert: fix the mapping or `policy.lossy`, `policy.fractional_seconds`, `policy.zero_date`, then `dfr start` again. `force` at the second question starts anyway: `run` sets them aside as dead letters |
| `no CDC record of a replicated table was read` (`no_records`) | nothing changed in the replicated tables during the sample, so the conversion was not tried; the start goes on. To try it, write a test row in DSQL, then `dfr run --dry-run --duration 2m` (it writes nothing) |
| `✗ target  the writer instance ... is not an instance of the clone dfr setup clone made` | `target.host` does not reach the clone: see where it points with `dfr config target.host` |
| `! target  target.host was not written by dfr setup clone` | a host typed by hand: check that it is the clone made at the cut over, then accept it |
| `✗ run account ...` or `✗ _dfr_meta the init account lacks a privilege` | the account is not the admin user; the line names the privilege ([runbook, Database accounts](runbook.md#database-accounts)) |
| `✗ replication slots ...` (PostgreSQL) | the migration's slot came with the clone. Run the `pg_drop_replication_slot` command under it (on **the clone**) |

`not started: run exited with code 2 ...` names why `run` stopped after it started: `dfr check` shows
what stops it (runbook, Why run does not start), and `dfr logs --errors` what `run` logged.

> [!WARNING]
> `mapping.exclude_tables` takes exact `schema.table` names, one per entry. A pattern such as
> `app_demo.*`, or a typo, matches nothing, so nothing is excluded (init warns). For whole
> schemas use `mapping.include_schemas`. Check the `N excluded` count on the mapping line.

### Step 8. Wait until a rollback is possible [host]

```bash
dfr status --wait
```

It looks every 10 seconds and ends by itself at `READY` (exit 0), then shows that screen once;
in a terminal a line under the prompt says what it waits for (`waiting for READY: DEGRADED
(...) · 2m of 30m · Ctrl-C stops`). It waits 30 minutes at most (`--timeout 2h` for longer, up to
24h), then shows the last screen with its verdict's exit code and `not READY after 30m: the wait
ended (DEGRADED)`. `FROZEN` ends it at once (exit 4). Ctrl-C ends only the wait; the service
keeps running. To watch every change instead, `dfr status --watch` refreshes every 5 seconds
until Ctrl-C (`read 14:32:10 UTC · refreshes every 5s · Ctrl-C to exit`).

- Right after the start: `DEGRADED  run started 20s ago and has not judged replication yet`
  (it judges replication within a minute).
- `READY  replication is current; N of M tables not verified yet: a rollback refuses them until
  they match` comes within minutes; `READY  replication is current (lag 1.8s): safe to roll
  back` once the first verification round has compared every table row by row (hours on a large
  database; `dfr status --verbose` shows the table it is on and how far it has got). Its `next:`
  line follows the round (`dfr status --watch`) and, after a minute of comparing, says how long
  it has left, rounded up to 5 minutes (`next: continuous verification compares them now, about
  2h 5m left (around 16:40 UTC); to follow it:`), or, with continuous verification off, says to
  run `dfr verify` while DSQL is up.
- **`verify_mismatch` right after the start** usually means DSQL and Aurora already differed at
  the cut over, for example columns the migration left out (NULL in DSQL). Read
  [When verification reports differences](#when-verification-reports-differences) (part D) before
  you "fix" it.

---

## Part D. Day to day

### Reading `status`

Start everything with `dfr status`. The first line is the verdict; every reason under it says
what to do, ends with its code in brackets (the key of the runbook's "Status reasons" table),
and has its commands on lines of their own. When you do not know what comes next, `dfr` alone
reads the host's state and names one command; it changes nothing.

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

`dfr status --verbose` adds every row (`--watch --verbose` follows them):

```
dfr 0.1.0 status: /etc/dsql-fallback-replicator/config.yaml
READY  replication is current (lag 1.8s): safe to roll back

  Lag                 1.8s · last change applied 14:32 UTC (4s ago)
  Changes applied     61,330 in the last hour
  Not applied yet     0 held · 0 dead letters · 0 incomplete transactions
  Shards              2 of 3 active
  Tables              45 ok · 0 with warnings · 0 infeasible · 1 excluded
  Last verified       45 of 45 tables verified
                      · oldest match 11:32 UTC (3h ago): app.orders
  CDC stream          ACTIVE
  Service             pid 4123 · up 3d 2h
  Target              the clone app-fallback of app, as the first
                      init recorded
  Safety margin       6d 23h until unapplied changes expire (retention 168h)
  Notices             no SNS topic: nobody is told when the verdict changes
                      → to be told, set one, then run the preparation again
                        (runbook, Infrastructure):
    dfr config set "observability.sns_topic_arn=<sns-topic-arn>"
  Updated by run      14:31 UTC (12s ago)
```

| Verdict | Exit code | Meaning |
|---|---|---|
| READY | 0 | replication is current. `safe to roll back`: every table matched DSQL since its last reload. `N of M tables not verified yet`: a rollback now refuses those tables until they are verified, or you accept them |
| DEGRADED | 1 | replication runs; something needs a look before a rollback |
| BROKEN | 2 | replication cannot be trusted right now: act |
| (unavailable) | 3 | no status (configuration error, target unreachable) |
| FROZEN | 4 | the rollback is done: the target belongs to the application |

| Row | Meaning |
|---|---|
| Lag | what a rollback now could lose (RPO), and when the last change was applied. `not measured` while the canary cannot be written to DSQL; `not measured (run down)` while run is not running, whose last figure is not the lag now |
| Changes applied | changes applied in the last hour; while run is down, `none since run stopped` and the count of its last hour |
| Not applied yet | records waiting on a UNIQUE conflict (held) · dead letters · partly arrived transactions. All 0 before a rollback |
| Last verified | how many tables have matched DSQL row by row since their last reload, the oldest match, the tables not verified yet |
| Service | `run`'s systemd unit: running with its pid and uptime, or why not |
| Resync | a reload of tables (admin resync) running or left unfinished, and how far it is |
| Safety margin | how long the replicator can stay stopped before unapplied changes expire from Kinesis |

A `·` line is a note: listed without lowering the verdict (mapping warnings in the first 30
days, an overdue rollback dry run, no SNS topic). The no-SNS-topic note is on READY's screen
only; under a DEGRADED or BROKEN reason the `Notices` row of `--verbose` has it, with its
command. The exit code is the verdict, for scripts and
monitoring; `status --json` has everything as JSON.

The reasons you will see most:

| Reason | Verdict | First action |
|---|---|---|
| `process_down` | BROKEN | `dfr start`, then `dfr logs`; `dfr check` says what stops it |
| `starting` | DEGRADED | `run` has just started and judges replication within a minute: `dfr status --wait` ends once it is READY |
| `dlq_pending`, `dlq_threshold` | DEGRADED, BROKEN | `dfr admin dlq`, fix the cause, `dfr admin dlq replay --all` |
| `verify_mismatch` | DEGRADED | see "When verification reports differences" below |
| `resync_running` | DEGRADED | a reload runs: `dfr status --wait --timeout 24h` ends once it is READY; no rollback until it ends |
| `resync_unfinished` | BROKEN | an interrupted reload: run the command the reason gives again |
| `table_warnings` | note (READY) | read once with `dfr status --tables --verbose`; listed for the first 30 days |
| `canary_lag` | DEGRADED | usually a write burst; if it lasts, check the target's load and `concurrency.workers` |
| `canary_stalled` | BROKEN | the CDC stream's state, `status --verbose`, `dfr logs`, and the CloudWatch metrics |
| `headroom_low`, `headroom_critical` | DEGRADED, BROKEN | bring the target back; if that takes long, raise the Kinesis retention now |
| `unmapped_new` | DEGRADED | a new table in DSQL: create it on the target, `dfr admin mapping refresh`, then copy its rows |
| `sentinel` | BROKEN | repeated fatal errors stopped the restarts: read the logs from the time the reason gives, fix the cause, then `dfr start` (it shows why they stopped and clears the stop after `yes`) |
| `dry_run_overdue` | note (READY) | no rollback dry run for 30 days: `dfr rollback --dry-run` |
| `hold` | DEGRADED | minutes old: wait. Older with no lag: usually a duplicate DSQL allowed (a UNIQUE constraint DSQL lacks). `status --verbose` names the constraint |

`run` also publishes CloudWatch metrics (the lag, the rows applied, dead letters and holds, the
tables that differ from DSQL), for your own dashboards or monitoring.

### When verification reports differences

`dfr verify --tables app.orders` compares one table now and shows sample keys and the
columns that differ; it asks you to type `verify` first, since it records the result. Decide
**which side is right** before you change anything:

- **Rows changed since the cut over differ**: a replication problem. Wait five minutes without
  DSQL writes and check again with `--wait-for-replication`; if it stays, follow the runbook
  (Verification).
- **Only rows nobody changed since the cut over differ** (verify's item ends
  `; none on a row the replicator wrote`), in the same columns (for example `shipping_address`
  NULL in DSQL because the migration left the column out): DSQL and Aurora started with different
  data. Replication is fine. Fix the data where it is wrong.

> [!CAUTION]
> `dfr admin resync --tables ...` makes the target equal to DSQL: it **replaces the target's
> rows with DSQL's, NULLs included**, copies rows DSQL has that the target lacks and deletes
> target rows DSQL does not have. In the second case above it would overwrite the target's good
> values with DSQL's NULLs. Use it only when DSQL holds the right data. It first shows the row
> counts and what it would change. In a terminal it then asks you to type `yes`, and runs in the
> background while `run` keeps replicating: `dfr status` follows it (with the time it has left,
> once it can tell), and `dfr logs` shows its log, each line with `resync · ` after the level
> (`dfr logs --resync`: its lines only). In a script, `--yes` runs it without the question, in
> the foreground (runbook, Reloading tables (admin resync)).

### What was done, and when

`dfr logs --activity` lists the latest commands run on the host: when (UTC), who, the command,
its exit code and how long it took, `run`'s starts and stops included. Under the commands that
make the day's record (start, stop, init, rollback, teardown and the admin commands that change
something) it also keeps their screen output, with the word typed at a question
(`dfr logs --activity --output`). `observability.activity_log_verbose: true` keeps it for every
command that changes something (also configure, config set and verify), `false` for none. The
file is `/var/log/dsql-fallback-replicator/activity.log`
([runbook, Activity log](runbook.md#activity-log)). `--since`, `--until` and `--grep` choose the
commands as journalctl's do, in UTC: `dfr logs --activity --since -1h` lists the last hour's,
`dfr logs --activity --since yesterday --grep teardown` yesterday's and today's teardowns.

A bug in dfr (`unexpected internal error: a bug in dfr`) leaves its masked traceback in
`/var/log/dsql-fallback-replicator/crash/` and names the file on its `trace:` line: to report it,
attach that file and what `dfr --version --verbose` prints to a GitHub issue, without running
the command again ([runbook, Crash files](runbook.md#crash-files)). The file is dfr's (mode
0640): read it with `sudo cat` and the path the `trace:` line names, for example
`sudo cat /var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt`.

### What recovers by itself, and what needs you

**Nothing to do:** an EC2 restart or a crash (systemd restarts it; it resumes from its
checkpoints), a target failover or short outage (it retries without a limit; changes wait in
Kinesis), a rotated secret (it reads the secret again after an authentication failure), a DSQL
outage (the changes already in Kinesis keep flowing; the lag is `not measured`), Kinesis
throttling or resharding, a hold that clears within minutes.

**Needs you** (procedures in the runbook). A command that changes data (`dlq replay`,
`checkpoint reset`, `resync` and the like) shows what it would do first; in a terminal it asks
you to type `yes`, and in a script `--yes` skips the question. `dlq purge` asks for `purge`: a
pending dead letter is a change the target never got, so the purge records it, and after the
purge a rollback reads its table as not verified until it is verified again
(`dfr verify --tables schema.table`) or reloaded.

| Situation | What to do | runbook |
|---|---|---|
| records that could not be applied | fix the cause, `dfr admin dlq replay --all` | Dead letters |
| an outage longer than the Kinesis retention | `dfr admin checkpoint reset --all --to oldest`, `dfr start`, then reload and verify | Kinesis retention exceeded |
| CDC stream FAILED | a new CDC stream (`cd ~/dfr-setup && ./dfr-run stream` in the admin shell), then the commands it prints for the host | CDC stream FAILED |
| a new table or column in DSQL | create it on the target first, `dfr admin mapping refresh`, copy its rows | Adding and excluding tables |
| a password changed with `password_env` | `dfr config set-password <variable>`, then `dfr start` (it restarts run after asking) | Database accounts |
| a setting to change | `dfr config set KEY=VALUE`, then what it prints next (`dfr start`) | Configuration files (config.d) |
| upgrading the replicator | follow the runbook: install the new version (`install.sh` says under its verdict whether it migrates `_dfr_meta`, one way: the version before cannot read it after, and refuses a build older than the installed one's `_dfr_meta`), then `dfr start` (it checks, migrates `_dfr_meta` when the new version needs it, and asks first) | Upgrading the replicator |

Raise the Kinesis retention to survive longer outages (up to 8,760 hours; beyond 24 hours and 7
days is charged separately):
`aws kinesis increase-stream-retention-period --stream-name <kinesis-stream-name> --retention-period-hours 336`.

---

## Part E. Rolling back to Aurora

With target.existing, a rollback makes that database the application's again: dfr changed none of
its settings.

### The dry run (every 30 days)

A rollback that has never been practised cannot be trusted. Practise within the first weeks after
the cut over and then monthly:

```bash
dfr rollback --dry-run
```

It runs every check of a real rollback, the trust report and the plan, and records the dry run
in `_dfr_meta` (`dry_run_overdue` counts from it). It asks nothing and changes nothing else:
neither the data nor the replication state. Exit code 1 means a real rollback would refuse right
now. While the application writes to DSQL, the dry run passes and shows the writes as a look:

```
dry run recorded: rollback would proceed (checks took 4s);
nothing changed on the target
  ! writes  the application changed DSQL 16s ago: a rollback now would leave
            those changes in DSQL (--apply refuses while they arrive)
            → passes from about 11:28 UTC if no write arrives
            → before a real rollback, stop the application's writes to DSQL
              (getting started, Rolling back to Aurora) and check again once
              it passes, or accept them with --force (changes committed in
              DSQL after the freeze stay there):
    dfr rollback

trust report: 4 tables verified, the oldest match 11:24 UTC

plan:
  · first, freeze replication: run stops (exit code 4) and app-fallback
    (us-east-1, account 111122223333) belongs to the application
  · nothing to change in the target's sequences or triggers

next: nothing to do now; on the day of a real rollback, stop the
application's writes to DSQL first, then roll back in a terminal, which asks
before each step (getting started, The real rollback)
More: dfr rollback --dry-run --verbose (6 checks passed)
```

A real rollback refuses while those writes go on: you stop them first (step 1 below). Read the
result with the team. When a check fails, the dry run ends with
`next: fix the items above, then rehearse again` and `dfr rollback --dry-run`, then a line on
the other way: on the day of a real rollback, accept the failed checks on purpose (in a
terminal, the rollback asks before it accepts them).

### The real rollback

**1. Stop the application's writes to DSQL**, if DSQL still takes them. Every change committed
in DSQL after the freeze stays there. The `writes` check fails while application changes still
arrive; it passes once none was applied in the 20 seconds (twice
`evidence.canary_interval_seconds`) before `run`'s last status, which `run` writes every minute,
and no row in the full minute before it: up to three minutes after the last write. The `✗ writes`
item says when, under its text: `→ passes from about 14:35 UTC if no write arrives` (a lag too
high says `→ passes when the lag drops under 5s`). `dfr rollback --wait 5m` checks again every 10
seconds until such checks pass, then asks the same questions: it accepts nothing for you. It
waits only for the writes and the lag: when another check fails (dead letters, holds, tables not
verified), it stops before any question with `not waiting: ...; nothing changed`, and when a check
gets worse during the wait, it refuses (`rollback refused: 1 check got worse during the wait`).

**2. Wait for the lag to drop** [host]: `dfr status --wait --verbose`, which ends at `READY`
(exit 0): `Lag` under 5 seconds and `Not applied yet` reading `0 held · 0 dead letters · 0
incomplete transactions`. It does not judge the application's writes (the rollback's `writes`
check does). If DSQL is down the lag is `not measured` and `READY` never comes: watch
`dfr status --watch --verbose` until every open shard shows `behind 0.0s` instead, with `run`
running.

**3. Roll back** [host]:

```bash
dfr rollback
```

In a terminal this is the whole rollback, one question at a time:

1. the checks, and each `✗` with what to do;
2. when tables are not verified since their reload, or their match is old: `Type verify to
   verify ... now`, which compares them with DSQL and checks again;
3. when checks fail that may be accepted: `Type force to roll back although 1 check fails (it is
   recorded with the rollback), or press Enter to stop:`. What the accepted checks cover (lag,
   writes, tables not verified, differences, a target whose identity cannot be told) is not
   guaranteed. If DSQL is down, the lag cannot be measured, so `force` is always needed;
4. the reason, recorded with the rollback;
5. `Type rollback to freeze replication and hand app-fallback (us-east-1, account 111122223333)
   to the application, or press Enter to stop:`. The question and the plan's first line name
   the target as the configuration gives it: its cluster id and Region (from `target.host`)
   and its account (from the Kinesis stream's ARN), so that a staging and a production tab
   never look the same.

While the checks run, a line in the terminal says what they do (`scanning 12 foreign keys for
orphan rows`); it is erased before the result. Anything other than the word stops it, and nothing
changes. A check that cannot be accepted (the target is another cluster than the one the first
init recorded) ends it with `rollback refused: target.host is not the cluster the first init
recorded; nothing changed` and `next: point target.host at the clone, then roll back again`. A
verification that cannot run says `could not verify: ...; the checks above stand` and the
questions go on; one that fails a minute or more after the checks says how old they are, and
they run again first.

After the last answer, right before the freeze, it reads the lag, the writes, holds, dead
letters, incomplete transactions and the resync again: the time at the questions counts. What
got worse since stops it, also what `force` accepted (`rollback refused: 1 check got worse
during the checks; nothing changed`, the new finding under it as `now: …`). A resync started
since the checks always stops it, `force` or not: `force` accepts only the resync the checks
found running. Run `dfr rollback` again and decide on what it finds then.

One rollback runs at a time, and from its checks to its end it is in progress: `dfr` and
`dfr status` show `· in progress  dfr rollback by alice since 14:31 UTC, at its questions; a
rollback, resync or teardown is refused until it ends`. A second `dfr rollback` is refused at
once (`rollback refused: dfr rollback by alice is in progress ...; nothing changed`), and so is a
resync or a teardown; the dry run is not. A rollback ended by Ctrl-C before the word says
`stopped (Ctrl-C) at the checks: nothing changed`. Its questions wait as long as nobody answers,
and keep the lock: a terminal left at them refuses every other rollback until its process ends.
The refusal says who to ask (answer it, or press Ctrl-C there) and which process it is
(`pid 4242 on ip-10-0-1-5`); at its questions it has changed nothing, so once you know it was
left there, `sudo kill 4242` on that host ends it and frees the lock
([runbook, Commands in progress](runbook.md#commands-in-progress)). A rollback past its word is
never stopped: let it finish.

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

The rollback freezes replication, moves sequences and AUTO_INCREMENT past the replicated keys,
re-creates the MySQL triggers init dropped, and records everything in `_dfr_meta.cutback_log`.
This cannot be undone: from now on the clone belongs to the application.

With `--force`, the checks it accepted are listed under `accepted with --force (recorded with
the rollback):`, below what still needs you before the application writes (the target, triggers
re-created as the rollback account, records to review); what the checks noted that needs
nothing is last, under `noted, nothing to do:`.

Without a terminal, `dfr rollback` is the dry run (it records it and changes nothing else; exit 0
`would proceed`, exit 1 `would refuse`). So is `dfr rollback` with its output piped (to `tee`,
say), and the screen names the pipe: a dry run that would proceed ends with a `next:` that
starts `stdout is not a terminal (a pipe?)`, one that would refuse with `accept them on purpose:
without the pipe (stdout is not a terminal here)` after its `next:`; on the day, run it without
the pipe, which asks. `dfr rollback --apply --reason "DSQL incident INC-1234"` (with `--force` to
accept failed checks; `--reason` must say why, not keep the placeholder `<why you roll back>`)
shows the same checks, trust report and plan in a terminal, and asks only for the word
`rollback`: a check that fails without `--force` refuses it there. With `--force` and a check
failing, the question ends `although 1 check fails (accepted with --force, recorded with the
rollback), or press Enter to stop:`. With its output piped, or with `--json`, it is refused
before the checks (`rollback refused: stdout is not a terminal (a pipe?), and --apply asks before
it freezes replication; nothing changed`, or `rollback refused: --json cannot ask, …`, exit 2):
run it without the pipe or `--json` to be asked. A script rolls back
with `dfr rollback --apply --yes --reason "DSQL incident INC-1234"`, which asks nothing; without
a terminal `--apply` rolls back at once, as before.

**4. Confirm** [host]: `dfr status` says `FROZEN  rollback completed at <time>`. If it says
`rollback not finished`, a step after the freeze failed: run `dfr rollback` again before moving
the application; it shows what is left, then asks (`Type rollback to finish the rollback of
app-fallback (us-east-1, account 111122223333)`), and skips the completed steps. The service is
stopped with exit code 4 ("frozen by the rollback"), which the unit counts as a clean stop and
does not restart (`systemctl status` may print `status=4/NOPERMISSION`: it is not a permission
problem).

**5. Keep `run` off at boot** [host]:

```bash
dfr stop --disable
```

**6. Make the clone production-ready, then move the application to its writer endpoint**
(`target.host`): the clone's script turned on its deletion protection; match the rest to the
original cluster (backup retention, readers, monitoring).

Keep `_dfr_meta`: its freeze record stops anyone who starts `run` by mistake from writing DSQL's
changes over the application's data. To go back to DSQL later, rebuild every table as in a new
migration (runbook, Returning to DSQL after a rollback).

---

## Part F. Taking the fallback down (runbook (m))

When DSQL is stable and the fallback is no longer needed (or after a rollback, once the
application runs on the clone), the teardown has two parts, one per machine, host first: the
host part still needs the policies the AWS part deletes.

**1. The host part** [host]:

```bash
dfr teardown
```

It shows what it will do on the host now (save the final status and trust report, stop and
disable run, drop `_dfr_meta` and the DSQL canary), what the admin shell deletes after, with the
Region and account it deletes them in (the CDC and Kinesis streams, the CDC role, the host's
policies, the clone's security group and parameter group), and what stays (the clone, the
original, the DSQL cluster, the host). Then it asks you to type `teardown`.
Without a rollback, the clone is only the replicator's copy, and it first asks whether to delete
it too: `Type delete to delete the clone too (a final snapshot is kept), or press Enter to keep
it:`. When trigger definitions it saved were never restored, the parenthesis says they go too:
`(a final snapshot is kept; 2 unrestored trigger definitions are dropped first, with _dfr_meta)`. After a
rollback the clone is the application's database and stays. The admin shell deletes the clone
only when the configuration names its original (`target.clone_of`) and the clone carries the tag
`dfr:fallback-of=<original>`, which the clone script puts on it; otherwise it is kept and said so
(without `target.clone_of` the host part does not ask).

While a step runs, a line in the terminal says what it does; a step that took 10 seconds or more
says how long. It ends with the admin shell's part:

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

If the drop of `_dfr_meta` stops (for example trigger definitions it saved were never restored
and the clone stays), it stops there with the command to run, and the AWS part waits. The
verdict says what happened to the DSQL canary when it was not dropped: kept for another
replicator on the DSQL cluster that still writes it; left to the DSQL admin role (when
`source.database_role` is not `admin`, with the statements to run as admin); gone with a deleted
DSQL cluster; or not checked because DSQL did not answer, with `dfr teardown` to run again once
it answers, before the AWS part deletes the host's policies. Run again after the host part, it
prints the admin shell's part again; when the canary was not checked, it checks it again first
(and drops what is left of it). While the canary is not dropped, `dfr` alone gives that
`dfr teardown`, not the AWS part; and the AWS part names the canary before it asks while the
host's policies are there, and, once they are gone (deleted by it or before it), lists it as
left, for the DSQL admin role, with its statements. The first of them, a `SELECT` run twice,
says whether another replicator on the DSQL cluster still writes the canary: keep it then, as
the host part does.

Before the clone (the preparation is done but `./dfr-run clone` never ran, for example when the
cut over is called off), there is no target and no `_dfr_meta`: the host part reads nothing,
saves no report and drops nothing. It stops and disables run (when its unit is installed),
writes its record and ends with:

```
host part done: run is off (no clone was made: nothing else to do here)

next: [admin shell] take the AWS part down; it shows what it deletes, then
asks (getting started, Taking the fallback down):
    cd ~/dfr-setup && ./dfr-run teardown

More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a
      new admin shell: another PC or person, or CloudShell in
      another Region)
```

The AWS part's script then says what it takes down on its first line, `the preparation for
<cluster> in <region> (no clone was made)`, deletes what the preparation made (the CDC and
Kinesis streams, the CDC role, the host's policy and, for MySQL, the parameter group `dfr-<h8>`)
and lists the clone and its security group under `not there:`. `dfr teardown --delete-clone` is
refused: there is no clone to delete.

**With a database that exists now** (`target.existing`) the teardown never deletes, stops or changes
it: the database and its data stay, and so do the accounts made for dfr on it (the done screen
prints their statements for its owner, not run). On MySQL the host part first creates the saved
triggers again as their definers; one it cannot create so is written to a statements file in
the state directory, `_dfr_meta` stays, and the database's owner creates it from that file, then
`dfr teardown` again finishes. `--delete-clone` is refused. The AWS part revokes only the ingress
rule the access script recorded, after the typed word (runbook, Taking the fallback down).

**2. The AWS part** [admin shell]:

```bash
cd ~/dfr-setup && ./dfr-run teardown
```

`dfr-run` gets the teardown's script from the host and shows its values; the script lists what it
would delete and what is not there, and asks you to type `teardown` (a script gives `--yes` to
`dfr-run` instead; without a terminal and without it, it deletes nothing and exits 2). It deletes
in order, waiting for each and skipping what is gone: the CDC stream, the CloudFormation stack if
there is one, the Kinesis stream, the CDC role, the host's policies, the clone with a final
snapshot when you chose to delete it, then the security group and the parameter group (each only
once no database uses it). The role `dfr-dsql-cdc` that earlier versions shared between
deployments stays unless you add `DELETE_LEGACY_ROLE=yes` on the run line. It never touches the
original cluster. In a terminal, a wait shows one line that changes every second
(`◌ the clone app-fallback: deleting, 4m 10s`). Its last line, `teardown done:`, names what
`stays (not touched):`, as the plan did: the clone you kept, the original, the DSQL cluster, the
host and `~/dfr-setup`, with this part's citation (step 3 below says what to do with each). A
clone you kept, tagged as the original's fallback, that stays with its deletion protection on gets,
just before it, the command that turns the protection off, for the day you delete it; never after a
rollback, when the clone is the application's database, and never for a clone tagged otherwise. If
a step fails, it says which (`✗ the Kinesis stream dfr-cdc was not deleted:` and AWS's answer),
and the last lines give the command to run again (it skips what is gone) and
`teardown not done: stopped at …`. A consumer registered on the Kinesis stream (another reader's)
is such a stop: AWS refuses with `ResourceInUseException` (`has registered consumers`), and
nothing after the stream is deleted. Deregister the consumer, then run it again: the script has
no way to keep the stream and go on. Ctrl-C during a wait stops the wait, not AWS: the verdict
says AWS goes on deleting it; run it again once it is gone. With nothing left, it says what is
not there, then
`teardown done: nothing of this deployment is left to delete` (or, with a canary the host part did
not drop, the item for it, as above).

It deletes only what was there before the host part. The script holds the host part's end,
`DONE_AT` (UTC, among the values `dfr-run` shows), and reads when the Kinesis stream, the CDC
streams into it and the clone were made. One made after it means another preparation has used the
same names since, so this script is an older copy (from shell history, or run with `--local`):
it deletes nothing, asks nothing and exits 1, even with `--yes`:

```
  ! kept: the Kinesis stream dfr-cdc (created 2026-12-09 05:02 UTC), the
    clone app-fallback (created 2026-12-09 05:40 UTC): made after this host
    part, so another preparation's

teardown not done: another preparation uses these names; this script, from
the host part's record (2026-12-04 09:12 UTC), deletes nothing
(getting started, Taking the fallback down)
```

Nothing is left to do for that copy. To take the later deployment down, run its own host part on
its host first, then `cd ~/dfr-setup && ./dfr-run teardown` in the admin shell, which fetches a
fresh script from the host; never an older copy with `./dfr-run teardown --local`. What it cannot
read a creation time for is kept the same way, named with `(no creation time it can read)`, and
the two lines then say what was found: `not known to be older than this host part, so maybe
another preparation's` and `another preparation may use these names`. To see what AWS answered,
run the same read in the admin shell; for the clone:
`aws rds describe-db-clusters --db-cluster-identifier app-fallback --query 'DBClusters[0].ClusterCreateTime'`.
An RDS instance still being created answers `None` (run the teardown again once it is
available), and a `cli_timestamp_format` in `~/.aws/config` other than `iso8601` (the default)
or `wire` gives a time the script does not read.

A rehearsal's file (`rehearsal.yaml`) is never taken down with `dfr teardown`, which is the
service's: its own host part, as root, leaves the service's unit alone. When the service's
`config.yaml` on this host reads the same Kinesis stream, its own AWS part in the admin shell
deletes only the rehearsal clone and its security group, since the service still uses the
rest; otherwise (no `config.yaml` here, or another stream) it deletes what the rehearsal made,
as its preview lists under `in AWS, after:`
([runbook, Rehearsal before the cut over](runbook.md#rehearsal-before-the-cut-over)).

**3. What is yours to remove:**

- database roles and accounts, only if you made them: in DSQL as admin, the role
  `dfr_replicator` (revoke what `dfr setup sql` granted it, then `DROP ROLE dfr_replicator;`); on
  the target, `dfr_run` and `dfr_admin`;
- the SNS topic of `run`'s notices, if you made one for this fallback;
- `~/dfr-setup` in the admin shell (the scripts and policy files);
- on the host, once `dfr` says both parts are done: dfr itself, its files and its service user,
  with the commands of [runbook (m), step 5](runbook.md#m-taking-the-fallback-down), or the host
  itself;
- the final snapshot of a clone the AWS part deleted, `<clone>-dfr-final-<yyyymmdd>`: it is
  charged for storage until you delete it
  (`aws rds delete-db-cluster-snapshot --db-cluster-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`;
  an RDS instance's:
  `aws rds delete-db-snapshot --db-snapshot-identifier <clone>-dfr-final-<yyyymmdd> --region <region>`);
- the clone you kept and the original cluster: this tool deletes neither (the clone's deletion
  protection is on).

**4. A new fallback on the same host** [host]. Once both parts are done, `dfr` says that nothing
is left, and the way to a new fallback (`dfr --verbose` adds when the host part was done and how
the Kinesis stream read):

```
taken down: both parts are done; nothing is left to do

More: a new fallback: move config.yaml and config.d away, then dfr configure
```

To prepare again on this host (another cut over, or a test from the start), install a new
configuration. `dfr configure` installs one only where none is installed (step 2), so first move
the earlier one away: `config.yaml` with its `config.d`, which holds the earlier clone's endpoint
and `cutover_at` and what `dfr config set KEY=VALUE` changed. With `config.yaml` moved and
`config.d` left in place, `dfr configure` refuses before its first question (`configure cannot
write yet: config.d holds values dfr wrote before`, step 2) and prints the move of the files in
`config.d` that dfr wrote:

```bash
D=/etc/dsql-fallback-replicator/taken-down-$(date -u +%Y%m%d-%H%M)
sudo mkdir "$D"
sudo mv /etc/dsql-fallback-replicator/config.yaml /etc/dsql-fallback-replicator/config.d "$D"/
dfr configure
```

`dfr configure` asks as in step 2 and ends with the bootstrap block; `dfr` gives the same, as on
a host never prepared (`not yet: the AWS preparation is not done (…)`, not `taken down`).
Go on from step 3. The earlier fallback's record and final reports stay in
`/var/lib/dsql-fallback-replicator`; the bootstrap block's `dfr setup` on the host ends that
record. Configure again only once the AWS part is done: the AWS part reads the configuration,
and refuses one of another DSQL cluster, Kinesis stream, Region, original or clone than the
record's. Installed before it, the same configuration changes nothing (`dfr` gives the AWS part
first); another one makes `dfr` say `with another configuration: …` with the value that differs:
move the earlier configuration back, then run the AWS part. Two things of the earlier fallback
can stay in the way: a clone you kept with the
new clone's name is the one the clone's script would use (delete it, or give the new clone
another name in `dfr configure`), and `~/dfr-setup` in the admin shell still holds the earlier
scripts and logs (remove it for a start from nothing; the bootstrap block makes it again).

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
- DDL is not replicated. Change the target first (`dfr shell target --write`), then
  `dfr admin mapping refresh`.
- The read-only shells (`dfr shell target`, `dfr shell dsql` without `--write`) use the
  database's read-only session settings: they guard against mistakes, and they are not a security
  boundary (a deliberate `SET` can lift them; on DSQL a terminal session is not guarded at all).
  Use `--write` to change something.
- The target does not enforce foreign keys while replicating; the rollback checks look for orphan
  rows.
- Tables without a primary key cannot be replicated: leave them out.
- MySQL cannot hold NaN, Infinity, out-of-range dates or ±infinity; `policy.lossy` decides (a key
  column's value is always rejected).
- DSQL allows 5 CDC streams per cluster, so at most 5 replicators per cluster. They share the
  canary table: keep the same `source.canary_schema` on all of them, because each one takes every
  canary change on the cluster as its own. The teardown keeps the canary while another
  replicator writes it.

The full list is in the runbook's "Known limitations".

---

## Commands at a glance

The rows down to the mapping only read and change nothing; the SQL shells open with read-only
session settings unless `--write`. A `dfr` command that changes something shows what it would
change and asks first.

| When | Command |
|---|---|
| what to do next | `dfr` (reads the host's state and names one command) |
| state | `dfr status`, `--watch`, `--wait` (until READY), `--verbose`, `--json` |
| would replication start, and why not | `dfr check` |
| logs | `dfr logs` (`-f` follows, `--errors`; `--since '2026-12-03 04:59 UTC'`; `--service` or `--resync`: one unit's lines) |
| what was run on this host, and when | `dfr logs --activity` (`--output`: with the screen output, if kept; `--since -1h`, `--grep WORD`) |
| see the configuration | `dfr config` (checked), `dfr config KEY` (the value and the file that sets it) |
| the mapping | `dfr status --tables` (`--verbose`: every table) |
| an SQL shell on the target or on DSQL (the replicator's account and TLS) | `dfr shell target`, `dfr shell dsql`: reads by default (not enforced), psql or mysql with read-only session settings, a guard against mistakes and not a security boundary; `--write` to change something; `-c "SELECT ..."`, `< file.sql` |
| print the preparation | `dfr setup` (in a terminal, the admin shell's block; `dfr setup \| less` for the script), or `dfr setup cloudformation`, `dfr setup sql` |
| install or upgrade | `sudo sh ~/dfr/deploy/install.sh` (an upgrade: runbook, Upgrading the replicator) |
| write the configuration | `dfr configure` (`--example`: every setting, only printed) |
| change the configuration | `dfr config set KEY=VALUE` (`KEY+=ITEM`, `KEY-=ITEM`, `KEY=`), `dfr config set-password <variable>` |
| run a script in the admin shell | `cd ~/dfr-setup && ./dfr-run clone` (also `prepare`, `stream`, `teardown`; with `target.existing`, `cd ~/dfr-setup && ./dfr-run access`); `cd ~/dfr-setup && ./dfr-fetch clone` only gets it, to read |
| start replication, or apply a configuration change | `dfr start` (it prepares the target when needed, checks, and restarts a running `run`) |
| stop replication | `dfr stop` (`--disable`: also at boot) |
| dry run / roll back | `dfr rollback --dry-run` / `dfr rollback` (in a terminal it asks); for scripts `dfr rollback --apply --yes --reason "..."` |
| compare a table with DSQL | `dfr verify --tables schema.table` |
| records that could not be applied | `dfr admin dlq`, `dfr admin dlq replay --id 17` / `--all` |
| a new table in DSQL | `dfr admin mapping refresh` |
| make a table equal to DSQL (**overwrites the target**) | `dfr admin resync --tables schema.table` (shows what it would change, then asks) |
| clear the restart stop | `dfr start` (it shows why restarts stopped, then clears the stop) |
| take the fallback down | `dfr teardown`, then `cd ~/dfr-setup && ./dfr-run teardown` |
| all commands | `dfr --help`, `dfr admin --help` |
