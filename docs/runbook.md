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

The life of a fallback, in order:

1. Prepare the AWS resources, the accounts and the host ([a](#a-infrastructure)).
2. Cut over and start replicating into the target, a clone of the original cluster or a database
   that exists now ([b](#b-start-order-around-the-cut-over)).
3. Day to day: `status` ([reading status](#reading-status)); each reason it shows ends with its code in
   brackets, and [status reasons](#status-reasons) gives the code's section here.
4. Run the rollback dry run every month ([l](#l-rollback-dry-run)); roll back if DSQL fails you
   ([k](#k-rolling-back-to-aurora)).
5. When DSQL is stable, take the fallback down ([m](#m-taking-the-fallback-down)).

Not sure what comes next? `dfr` alone reads the host's state and prints the one command to run
now; it changes nothing. Start every investigation with `status`. Its first line is the verdict.
Every reason under it ends with its code in brackets (`[hold]`); the table in
[Status reasons](#status-reasons) maps the code to a section of this runbook.

The examples run every command through `dfr`, the wrapper `install.sh` puts at `/usr/local/bin/dfr`:
it runs each command but help with the service's files, as the service user `dfr` or as root
([access and sudo](#access-and-sudo)). What each command reads, changes and asks is in
[read-only and write commands](#read-only-and-write-commands).

## Contents

- [Reading status](#reading-status)
- [Read-only and write commands](#read-only-and-write-commands)
- [Access and sudo](#access-and-sudo)
- [Exit codes](#exit-codes)
  - [How to read a screen](#how-to-read-a-screen)
- [JSON documents](#json-documents)
- [Activity log](#activity-log)
- [Crash files](#crash-files)
- [Debug lines](#debug-lines)
- [Commands in progress](#commands-in-progress)
- [Status reasons](#status-reasons)
- Preparation:
  - [(a) infrastructure](#a-infrastructure)
  - [(b) start order around the cut over](#b-start-order-around-the-cut-over)
  - [(c) adding and excluding tables](#c-adding-and-excluding-tables)
  - [configuration files (config.d)](#configuration-files-configd)
  - [using it as a continuous replica](#using-it-as-a-continuous-replica)
  - [using an existing database](#using-an-existing-database)
- Recovery:
  - [why run does not start](#why-run-does-not-start)
  - [(d) run is not running (process_down)](#d-run-is-not-running-process_down)
  - [replacing the host](#replacing-the-host)
  - [(e) long target outage](#e-long-target-outage)
  - [(f) CDC stream FAILED](#f-cdc-stream-failed)
  - [(g) Kinesis retention exceeded](#g-kinesis-retention-exceeded)
  - [reloading tables (admin resync)](#reloading-tables-admin-resync)
  - [(h) dead letters](#h-dead-letters)
  - [(i) restart stop after repeated crashes (sentinel)](#i-restart-stop-after-repeated-crashes-sentinel)
  - [other reasons](#other-status-reasons)
  - [(j) upgrading the replicator](#j-upgrading-the-replicator)
- Rollback:
  - [(k) rolling back to Aurora](#k-rolling-back-to-aurora)
  - [returning to DSQL after a rollback](#returning-to-dsql-after-a-rollback)
  - [(l) rollback dry run](#l-rollback-dry-run)
- Decommissioning:
  - [(m) taking the fallback down](#m-taking-the-fallback-down)
- [Downtime tolerance and Kinesis retention](#downtime-tolerance-and-kinesis-retention)
- [Security: IAM, database accounts and TLS](#security-iam-database-accounts-and-tls)
- [Known limitations](#known-limitations)

## Reading status

`dfr status` answers "is it safe to roll back now?" with one verdict:

| Verdict | Exit code | Meaning |
|---|---|---|
| READY | 0 | replication is current: a rollback now would be safe. `READY replication is current; N of M tables not verified yet: a rollback refuses them until they match` (or `… since their reload: …`) is READY too (exit 0), but `rollback --apply` still refuses those tables ([verification](#verification)); its `next:` follows continuous verification (`dfr status --watch`), with how long the round has left once it can tell (`, about 2h 5m left (around 16:40 UTC)`: below), or, when that is off, runs `dfr verify` while DSQL is up |
| DEGRADED | 1 | replication runs, but something needs attention before a rollback |
| BROKEN | 2 | replication cannot be trusted right now; act now: what the first reason's `→` line says |
| UNAVAILABLE | 3 | no status could be made (configuration error, target unreachable: [e](#e-long-target-outage)); also the planned "not yet" screens, `UNAVAILABLE  not yet: …`: the AWS preparation not done, no clone yet, replication not started yet ([why run does not start](#why-run-does-not-start)) |
| FROZEN | 4 | `rollback --apply` has run: the target belongs to the application; the freeze is the only reason shown, after an unfinished apply's ([k](#k-rolling-back-to-aurora)) |

By default it shows only what you must know or do: the verdict, the reasons that need a look (each with what to
do), and one `More:` line. Each reason ends with its code in brackets, which has a row in
[status reasons](#status-reasons):

```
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

`--watch` redraws the screen every 5 seconds (the verbose one with `--verbose`) until Ctrl-C; its last line says
when it was read. `--wait` reads it every 10 seconds until READY (or FROZEN, or a verdict that waiting does not
heal), 30 minutes at most (`--timeout`), then shows it once and exits with the verdict's code. `--json` gives
everything as versioned JSON, the reason codes in `reasons[].code` ([JSON documents](#json-documents)); with
`--watch`, one JSON line a refresh.

`dfr status --verbose` adds the title, every reason and its rows (then per shard and per table); the ones that need
explaining:

| Row | Meaning |
|---|---|
| Lag | how late the last canary arrived: what a rollback now could lose (RPO), then when the last change was applied. `not measured` while the canary cannot be written to DSQL ([canary writer](#canary-writer)); `not measured (run down)` while run is not running, whose last figure is not the lag now |
| Changes applied | changes applied in the last hour; while run is down, `none since run stopped` and the count of its last hour |
| Not applied yet | records waiting on a UNIQUE conflict (held), dead letters and partly arrived transactions; all must be 0 before a rollback. After a rollback: `Left at the freeze` |
| Last verified | how many tables have matched DSQL row by row since their last reload (`N of M tables verified`), how many differ now, the oldest match, the tables not verified since their reload and the progress (a verify process that is down, the round, a re-check, the table being compared) |
| Resync | a resync that runs, or the last one: its tables, rows and who started it ([reloading tables](#reloading-tables-admin-resync)); a running one adds `about 40m left` once it can tell (below) |
| Service | the systemd unit as systemd sees it (state, pid, since, restarts); without systemd, run's pid and uptime |
| Safety margin | how long the replicator can stay stopped before unapplied changes expire from Kinesis |
| Notices | where run's SNS notices of a verdict change go, or the command that sets a topic; the preparation runs again after it ([infrastructure](#a-infrastructure), step 5) |

**Time left.** A long comparison or copy says how long it has left once it can tell: the first
round of continuous verification in READY's `next:` (`next: continuous verification compares them
now, about 2h 5m left (around 16:40 UTC); to follow it:`), a running resync in its reason and its
Resync row (`· about 40m left ·`), and `dfr verify`'s live line (`app.orders  [3/45]  1.2 M of
about 4.0 M rows · 3m 10s · about 9m left`, for that table). The rate is the rows done over the
seconds spent comparing or copying only (never a pause for lag, a reload or a re-check), applied
to the rows left (each table's estimate: its last pass, the newest resync's count, else the
target's own statistics). There is none before a minute of that work and 10,000 rows: an
estimate from the first seconds is wrong by hours. It is rounded up to 5 minutes, the clock time
too. The JSON has the seconds, unrounded: `verify.round_eta_seconds` and `resync.eta_seconds`,
absent until there is one ([JSON documents](#json-documents)). It is an estimate: a table whose
rows are wider than the others' takes longer than its count says.

Notes (`·`, verdict READY) are listed after the reasons without lowering the verdict: mapping
warnings in the first 30 days after the first run (`table_warnings`), an overdue rollback dry run
(`dry_run_overdue`: `no rollback dry run for 30 days`, with `dfr rollback --dry-run`), a
configuration changed since `run` loaded it (`config_not_applied`) and the notices line when no
SNS topic is set (READY only: DEGRADED and BROKEN leave it to `--verbose`'s Notices row). Read them once; they
need no fix before a rollback.

Reasons come most severe first: BROKEN before DEGRADED, and within DEGRADED a running resync and
the ones that change what a rollback brings back (`verify_mismatch`, `verify_failing`,
`columns_not_replicated`, `unmapped_new`) before the rest. The default screen keeps to 30 lines:
at most five reasons are shown, fewer when long ones would push it past that, and the `More:` line
counts the rest (`More: dfr status --verbose (2 more items)`).

`dfr status --tables` shows the tables that need a look, each with its command, `--tables
--verbose` every table, how it maps and its warnings, and `--tables app.orders,app.items` those
tables. It exits 0, or 3 when it cannot read the catalogs.

## Read-only and write commands

**The principle.** A command that only reads changes nothing: not the target, DSQL, AWS, the
configuration, the environment file, `_dfr_meta` or the state directory. What it writes is its
line in the host's [activity log](#activity-log) and, on a bug in dfr, a [crash file](#crash-files).
Every change is made by a command whose name says the action; in a terminal it shows what it will
change and asks for a word, and scripts give `--yes`.

| Class | Commands |
|---|---|
| read-only | `dfr` alone (the next step), `dfr status` (`--watch`, `--tables`), `dfr check`, `dfr logs` (`--activity`), `dfr config` (`KEY`, `--changed`, `--file`), `dfr admin dlq`, `dfr admin transactions`, `dfr admin checkpoint`, `dfr admin mapping export`, `verify --pk`, `dfr setup` (any form: it only prints), `run --check` and `run --dry-run`, `dfr configure --example` |
| reads by default, not enforced | `dfr shell target` and `dfr shell dsql` without `--write`: the session settings make it read, but a `SET` or `\!` can write or read the service's files; an operator's command, [the read-only shells](#sql-shells) below |
| write: shows, then asks | `dfr configure`, `dfr config set KEY=VALUE`, `dfr config set-password NAME`, `dfr init`, `dfr start`, `dfr stop`, `dfr verify`, `dfr rollback` (every form: `--dry-run` writes only its audit row), `dfr teardown`, `dfr shell target --write` and `dfr shell dsql --write`, `dfr run` in a terminal, the admin verbs (`resync`, `checkpoint reset` and `replay`, `mapping refresh`, `dlq replay` and `purge`, `state unfreeze`, `reset` and `drop`, `transactions ack`), and in the admin shell `./dfr-run prepare`, `clone`, `access`, `stream` and `teardown` |
| machine | `run` under systemd, `run --check --json` and the other children `dfr start` runs, `config set --by setup-clone` (the clone script, with `--yes`), the transient unit of a background resync |

The service's commands say what happened, in one line:

| Command | Does |
|---|---|
| `dfr start` | prepares the target when it is not prepared (init's changes are shown first), checks as `run` would (`dfr check`), samples the conversion for 30 seconds before the first start, shows what it starts and asks, then `systemctl enable --now`: now and at every boot. When the check says no, nothing starts; when it cannot tell (the target or Kinesis out of reach), it refuses before the first start (exit 3) and, after it, starts anyway and says so (`cannot tell (…); starting anyway`): `run` waits for them. On a running unit it restarts `run` only when a configuration file or the environment file changed since `run` started (it checks and asks first); else it says `already running … nothing changed since it started` (to restart anyway: `dfr stop`, then `dfr start`). A start that systemd then sees fail names the reason from the [activity log](#activity-log). It also clears the restart stop of [i](#i-restart-stop-after-repeated-crashes-sentinel), after showing why it was there |
| `dfr stop` | asks, then `systemctl stop` (it starts again at the next boot); on a stopped unit `not running: nothing to stop`. `--disable`: `systemctl disable --now`, after a rollback, or to keep it off at boot |
| `dfr logs [options]` | `journalctl` of the service and of a background resync, with `-e` when no option is given (`-f`, `--since '…'` in UTC, `-n N`); `--errors` shows only the errors. Each of `run`'s JSON records is one line: `01:49:39 UTC  ERROR  run stopped after a fatal error · code=2` (the time, today's without its date; the level; the message; then the fields as `key=value`; a traceback under it). The journal keeps the JSON: `--output cat` shows the records as `run` writes them, `-o json` journald's entries, `-x` journalctl's own lines with its explanations. `--service` shows the service's lines only, `--resync` a background resync's only (one of them); a resync's lines read `resync · ` after the level. Only these options reach journalctl ([activity log](#activity-log) for `--activity`, which takes `--since`, `--until` and `--grep` too). journalctl reads and shows its times in UTC here (`TZ=UTC`), as every time dfr prints: `--since '2026-12-01 09:00'` is 09:00 UTC whatever the host's timezone |

**Help reads nothing else.** `dfr --help`, a command's `--help`, `dfr --version` (`--verbose`)
and `dfr help TOPIC` read no configuration, ask nothing of AWS or a database, and write nothing,
not even an activity line. Through `dfr` they run as you, without sudo, in a clean environment
(`env -i`: `PATH`, `HOME`, `TERM`, `LANG`, `LC_ALL`, `COLUMNS` and `NO_COLOR` only), so they work
from an account that may not use sudo; `dfr --version --verbose` reads the installed parts as
`dfr` ([access and sudo](#access-and-sudo)). `dfr help TOPIC` shows a section of the guides or this runbook from the
copy installed on the host (`/opt/dsql-fallback-replicator/docs`), named as the screens cite it:
a title (`dfr help 'Create the clone'`, `dfr help 'runbook, CDC stream FAILED'`, a Korean title
for the Korean guide); or a citation or heading copied whole, even with its step number or letter
(`dfr help 'getting started, Step 5. Create the clone'`, `dfr help '(m) Taking the fallback down'`), a letter of this
runbook (`dfr help m`) or a code of its tables (`dfr help no_clone` prints that code's rows). Its
first lines are the document and the section, then the file on a line of its own. In a terminal
the section goes through `less`, which can run no command and open no other file
(`LESSSECURE=1`); one that fits on the screen just prints. A topic that names nothing exits 2
with the closest titles; a mistyped command
gets its help (`help stauts` names `dfr help status`), and an action of two admin groups
(`reset`, for one) names each, with `dfr admin --help`.

**What keeps a read-only command from writing** is the tool's own code, not a convention. Before
a read-only command runs, the process enters a read-only mode that every thread sees: its
connections to the target open read-only sessions (PostgreSQL `default_transaction_read_only`,
MySQL `SET SESSION TRANSACTION READ ONLY`) and its DSQL transactions begin `BEGIN READ ONLY`, so the
servers refuse a write; a file write or a process start outside its allow list (the activity log
line, `systemctl show`, the read-only shell's client, the MySQL driver's `lsb_release -a`) is
refused; and an AWS call other than
`Describe*`, `Get*` or `List*` is refused before it is made. A refusal never takes the command
away: it goes on and ends with a note on standard error, `note: dfr status is read-only and
refused a write (…); nothing was changed; a bug in dfr`, the crash file that holds each refusal
and the tool's line that reached it (`trace: …`, [crash files](#crash-files)), and `next: attach
the trace file and what this prints to a GitHub issue:` with `dfr --version --verbose`. Report it: it is a
bug. When the command itself ended in a bug whose error names its trace file, the note points at
that one (one crash, one file).

**What a write command does in a terminal.** It shows what it will change (`would change:`, `init
would change:`), then asks `Type <word> to …:` and goes on only when exactly that word is typed
after the question shows (what was typed before it does not count). The word is `yes`, except
`verify` for `dfr verify` and `dfr rollback --verify`, `rollback` for the rollback, `teardown` for
the teardown, `delete` for the teardown's clone, `purge` for `dfr admin dlq purge`, the
database's identifier for the first init or start on `target.existing`, and `force` to go on
although a check fails (a start whose sample found records that do not convert, a rollback that
accepts a failed check). Anything else, Enter included, stops it with `nothing changed: <word> was
not typed` and exit code 0 (`dfr rollback` keeps its own codes, [exit codes](#exit-codes)), but
for two: Enter at `delete` keeps the clone and goes on to the `teardown` question, and a
`dfr start` stopped after its init passed says `init's changes are made`. `config set-password`
asks for the password twice instead: that is its confirmation, and it never reads one from a
pipe. `dfr rollback --dry-run` is the one write command that asks nothing: it changes neither data
nor replication state, and records its audit row ([l](#l-rollback-dry-run)).

**Without a terminal** (a script, a pipe, cron), a write command without `--yes` changes nothing:
it prints the preview, `dry run: nothing changed`, and `next:` with the same command and its flag
(`next: start replication, confirmed:`, then the command with `--yes`). One rule for every one
of them: it exits **2**, so that a script, an `&&` chain or SSM Run Command (which shows exit 0 as
Success) never reads a preview as done. That holds for `init`, `start`, `stop`, `verify`,
`rollback --verify`, `config set`, `run --reset-crash-limit`, `dfr teardown`, every admin write
(`resync`, `checkpoint reset` and `replay`, `mapping refresh`, `dlq replay` and `purge`,
`state unfreeze`, `reset` and `drop`, `transactions ack`), `./dfr-run`, the AWS part's teardown
script and `shell --write`. A word not typed at the question is still exit 0: someone was asked
and said no. `dfr rollback` keeps its own codes: without a terminal it is the recorded dry run, 0
when it would proceed and 1 when it would refuse ([l](#l-rollback-dry-run)).

A terminal means both ends: standard input and standard output. With only standard input a
terminal (`dfr teardown | tee teardown.txt`), nothing asks either, since the word typed could go
to the other program of the pipe (`| less` reads the keyboard too). The preview then says why,
`dry run: nothing changed: stdout is not a terminal (a pipe?); …`, and gives two ways on: first
`next: run it without the pipe to be asked:` with the same command without `--yes`, then
`next: or <what it does>, confirmed:` with the command and its flag. An item's own offer does the
same: the teardown's clone item gives `dfr teardown --delete-clone` (`without the pipe`), not
its `--yes` form. Exit 2 as above. `dfr rollback` under such a pipe is its dry run; one that
would proceed says why in its last line instead of `nothing to do now`: `stdout is not a
terminal (a pipe?); on the day of a real rollback, stop the application's writes to DSQL first,
then run it without the pipe, which asks before each step (getting started, The real
rollback)`, with `dfr rollback` under `next:`; one that would refuse says it in its `Or,` line
(`without the pipe (stdout is not a terminal here)`). Without a terminal at all, and with
`--dry-run` typed, it keeps `nothing to do now`.

A script gives `--yes` (for the rollback `--apply --yes --reason "…"`), which asks nothing. A
command printed for a person, on a screen or in this runbook, never carries `--yes`: copied from
the screen it shows and asks. Only the non-terminal preview's `next: …, confirmed:` line and the
lines scripts run carry the flag. A rollback refusal's `Or,` line carries `--apply --force`, which
asks too: in a terminal it shows the checks again and asks for the word `rollback`.

**The read-only shells** (`dfr shell target`, `dfr shell dsql`) are psql or mysql opened with
read-only session settings ([SQL shells](#sql-shells)). The tool's own process writes nothing;
the client is another process, and the session settings are what guards it. They guard against
mistakes, not against a person who sets them back: they are not a security boundary. To write on
purpose, `--write`, which asks.

**Old names** keep working through the 0.x releases, the admin shell's too: each runs as its new command and names it
in one line on standard error.

## Access and sudo

**Who runs what.** `dfr` runs each command through sudo with the service's files: its configuration
(`/etc/dsql-fallback-replicator/config.yaml`, with its [drop-ins](#configuration-files-configd)),
its state directory (`/var/lib/dsql-fallback-replicator`, where the sentinel is) and its
environment file (`/etc/dsql-fallback-replicator/env`), named on sudo's command line
(`DFR_WRAPPER`, `DFR_STATE_DIR` and `DFR_ENV_FILE`, and `TZ=UTC` for journalctl). Every command
reads them as `run` gets them from systemd, and a `password_env` password reaches `init`, `status`
and `rollback` from there ([database accounts](#database-accounts)). Most commands run as the
service user `dfr`, so `status`, `dfr config` and `dfr check` see what `run` sees. The commands
that write root's files or drive systemd run as root: `dfr configure`, `config set` and
`config set-password`, `dfr start`, `dfr stop`, `dfr teardown`, the launch of `admin resync` (the
resync itself runs as `dfr`) and `dfr logs`'s journalctl
([read-only and write commands](#read-only-and-write-commands)). Help and the version (`-h`,
`--help`, `dfr help`, `dfr --version` without `--verbose`) run as you, without sudo.

**What the account needs** is full sudo with `SETENV`: as root and as `dfr`, with the variables
above. `ssm-user`, the account of a Session Manager session, has it (`ssm-user ALL=(ALL)
NOPASSWD:ALL`), and so has `ec2-user`. A narrower rule, such as one that lets an account run only
the program as `dfr`, is not enough: it passes the check below, then sudo refuses the call
(`sudo: sorry, you are not allowed to set the following environment variables: …`), and the
commands that run as root need root too.

**The check.** Before a command runs, the wrapper asks sudo whether it may run it (`sudo -n -l`,
which runs nothing and asks nothing). When sudo says no and the command runs in a terminal, sudo
asks for the password once (`sudo -v`), `dfr logs` before its pipe, and once it is taken sudo
itself judges the command (a policy such as `timestamp_timeout=0` keeps no ticket for a second
check); without a terminal (SSM Run Command, cron, a script) it asks nothing (`sudo -n -v`: a
rule with `NOPASSWD` passes). When sudo will not, the program says so, as you, and writes no
activity line:

```
error: sudo does not let ec2-user run commands as dfr, the service user
  why: dfr runs each command through sudo, as dfr or as root, with the
       service's files named (SETENV); sudo -n -l said no, or wanted a
       password with no terminal to ask in

  next: run it from an account with full sudo (SETENV), such as ssm-user in
        Session Manager; what such an account needs:
    dfr help "Access and sudo"
```

| Code | Meaning | What to do |
|---|---|---|
| `sudo_refused` | sudo would not run the command as `dfr` or as root for this account, or wanted a password with no terminal to ask in (exit 3 for `dfr` alone, `status` and `check`, which cannot tell; 2 for every other command; `--json`: `error.code`) | run it from an account that may use sudo with `SETENV`, such as `ssm-user` in Session Manager, or give the account such a rule (below) |

**The SQL shells** (`dfr shell target`, `dfr shell dsql`) read by default and do not enforce it:
the session settings make them read, but a `SET` or a client command (`\!` in psql) can change
the target or read the service's files as `dfr`. A shell is an operator's command: give it to the
people who may operate the fallback ([SQL shells](#sql-shells)).

**Who ran what** (attribution). The [activity log](#activity-log) names the OS account that ran
each command; through Session Manager that is `ssm-user` for everyone. To tell people apart:

- Session Manager's Run As, one OS account per person: the preference `runAsDefaultUser`, or
  the tag `SSMSessionRunAs` on each person's IAM user or role, naming an account that exists on
  the host. Each such account needs sudo as above, for example through a group, with a file
  written by `visudo` (it checks the file before it is used, and opens an editor):

  ```bash
  sudo groupadd dfr-operators
  sudo usermod -a -G dfr-operators <account>
  sudo visudo -f /etc/sudoers.d/dfr-operators
  ```

  with the line `%dfr-operators ALL=(ALL) NOPASSWD:SETENV: ALL` in it, as `ssm-user`'s has
  `NOPASSWD`: a Run As account has no password, and Session Manager has already signed the
  person in through IAM. Without the line the wrapper's sudo is refused (`sudo_refused`). To
  keep a password instead, leave `NOPASSWD:` out and give each account one (`sudo passwd
  <account>`): sudo asks for it once per terminal (`sudo -v`), and a command without a terminal
  (SSM Run Command, cron, a script) is refused.
- Or keep `ssm-user` and read who it was in AWS: CloudTrail's `StartSession` and `SendCommand`
  events name the IAM principal, and Session Manager's session logging (to CloudWatch Logs or
  S3) keeps what each session typed.

**Deferred, with the reason.** Watch and operate tiers, an account that may only read (other15 of
the 2026-12-09 CLI benchmark): sudo cannot tell a read from a write by the program's words, so a
narrow rule needs a fixed root-owned entry point first, one that sets the service's variables
itself and runs `python -I`, then a gate after the words are parsed, from the command registry
(no `--set`, `setup`, `shell` or `run` for a watcher). Until then every account that runs dfr may
run all of it.

**The wrapper** is a file (`deploy/dfr`, which `install.sh` installs as `/usr/local/bin/dfr`), so
it works in any shell, the `sh` a Session Manager session starts in included. It routes on the
command's first words and passes over `--debug`, `--no-color` and `--set KEY=VALUE` (or
`--set=KEY=VALUE`) wherever they stand: `dfr --debug start` runs as root as `dfr start` does, and a
`--set`'s value is never read as a command. In `dfr logs`, `--no-color` drops the color from
journalctl's own lines too.

- `--set KEY=VALUE` holds for one command, which says so on standard error first (`with --set
  concurrency.workers=2 (this command only; the service runs without it)`). Only the commands that
  read (not `dfr config`, `dfr logs` or `dfr setup`, which show the files, the journal and the
  scripts as the service has them), `run`, and `rollback --dry-run` (not with `--verify`) take it.
  Every other command refuses it (exit 2, nothing runs) and says why; one that acts with the
  service's configuration names `dfr config set KEY=VALUE` with the values given, for a key `config
  set` knows: the lasting way ([configuration files](#configuration-files-configd)). A rollback's
  failed check is accepted with `--force` (in a terminal, by typing `force`), never with a `--set`.
- sudo drops `DFR_CONFIG` and every `DFR__…` variable of the caller's shell, and the wrapper says
  so on standard error, naming no value (`dfr: this shell's DFR_CONFIG is not used: sudo drops
  it`): put `DFR__` values in the environment file. `dfr --config NAME` before a command, the
  name first, runs it with `/etc/dsql-fallback-replicator/NAME.yaml` (a file of its own there,
  never a link) in place of the service's: a [rehearsal](#rehearsal-before-the-cut-over)'s, which
  `dfr configure --rehearsal NAME` writes.
- Options are never abbreviated (`--a` is not `--apply`), and one outside its mode is refused
  with exit 2, not ignored: `run --duration` or `--max-records` without `--dry-run` (`run
  --duration 120` would start the real replicator), `run --json` without `--dry-run` or
  `--check`, `rollback --force` or `--reason` without `--apply`, `verify --show-values` without
  `--tables` and `--pk`, `verify --pk` with a whole table's option (`--max-dsql-qps`,
  `--skip-extra-rows`, `--wait-for-replication`), `admin dlq --raw` without `--json`, and
  `--verbose` or `--json` before a command (`dfr status --verbose`: before a command they belong
  to `dfr` alone). `-v` is `--verbose` wherever `--verbose` is taken.

## Activity log

Every command run on the host leaves one line in `/var/log/dsql-fallback-replicator/activity.log`
when it ends (`observability.activity_log`; `null` turns it off): the time in UTC, who ran it
(the user behind the `dfr` wrapper's `sudo`, or `systemd`), the command without the configuration
file, its exit code, how long it took and, for a failure, the error. `run`, the service, also
writes a line when it starts, and a rollback, a resync and the teardown write one once they hold
their lock (`→ started`). Secrets are masked as in every message.

```
2026-12-02T05:12:03Z  ssm-user  start  → exit 0 · 21.4s · running, pid 41234
2026-12-02T06:00:10Z  ssm-user  stop  → exit 0 · 4.1s · declined at the prompt
2026-11-30T09:12:03Z  ssm-user  rollback  → exit 0 · 52.3s
2026-11-30T09:14:40Z  systemd  run  → exit 4 · 3d 2h
2026-11-30T09:20:12Z  ssm-user  dfr  → exit 0 · 0.8s · next: dfr stop --disable
```

A command that did something says what after its time: `start` and `stop` their result (`start`
after `init passed` when its init made changes), `config set` and `config set-password` what they
wrote, a background resync that it started; a write command that changed nothing says
`declined at the prompt`, `previewed (no terminal)` or, for `rollback --apply --json` at a
terminal, `refused: --json cannot ask`, `dfr` alone the command it printed, and `dfr setup` typed
in a terminal `the admin shell's block, not the script` (no preparation for `dfr` alone to count).
The children that `dfr start` runs write no line of their own. SQL given to `dfr shell target` with
`-c` is shown as typed (`-c "UPDATE app.orders SET status = 'paid' WHERE id = 9000001"`), and SQL
with a line break stays on the line in bash's `$'…'` form (`-c $'SELECT 1\nFROM t'`), which bash
reads back as typed. The line keeps the words typed, so an old name stays an old name there. A
command ended by a signal says so in its error: `interrupted` (Ctrl-C, exit 130),
`hung up (SIGHUP)` (129, the terminal went away) or `terminated (SIGTERM)` (143); the last two also
leave one record in the journal, `sudo journalctl -t dfr` ([exit codes](#exit-codes)).

`dfr logs --activity` shows the latest 20 (`-n N`), one line each within 76 columns (a longer one
cut with `…`: its `→ exit N · T` kept, and the first word of the command and of what follows,
`declined…`; `--output` shows it whole), each time as
`2026-12-02 05:12:03 UTC`, and writes no line of its own. The screen output of the commands that
make the day's record follows their line, indented with `    | `: `start`, `stop`, `init`, `rollback` in every form,
`teardown`, and the admin commands that change something (`resync`, `checkpoint reset` and
`replay`, `mapping refresh`, `dlq replay` and `purge`, `state unfreeze`, `reset` and `drop`,
`transactions ack`). The word typed at a question is kept with it (`yes`, `purge`, `teardown`), a
reason typed in free text is not (the rollback records it already). That is
`observability.activity_log_verbose` unset (`null`, also `dfr config set
observability.activity_log_verbose=`); `true` keeps every write command's (also `configure`,
`config set` and `verify`), `false` none. Never kept: a read-only command's, a shell's, `run`'s
own log, which the journal has, `status --watch`'s and `config set-password`'s. `dfr logs
--activity --output` shows it, masked as the line is, colors removed, at most 256 KiB a
command. `dfr configure` writes no `activity_log_verbose`, so a host keeps what it set. Past 10 MiB the
file moves to `activity.log.1`, so at most 20 MiB is kept. The directory is the unit's
`LogsDirectory=` (root:dfr would block `run` under `ProtectSystem=strict`); `install.sh` creates
it for the commands run before the first start. A host without the directory (a workstation)
writes nothing; one where it cannot be written prints one note on stderr.

**Filters.** `--since`, `--until` and `--grep` choose the commands before `-n` counts them, as
journalctl's do for the journal:

```bash
dfr logs --activity --since -1h
dfr logs --activity --since yesterday --until today --grep teardown
dfr logs --activity --output --grep 'refused'
```

A time is the journal's form, in UTC: `'2026-12-03 04:59 UTC'` (dfr's), ISO 8601,
`'2026-12-03 04:59'` or `2026-12-03` (UTC), `04:59` (today's), `-1h`, `'30m ago'` (`s`, `m`, `h`,
`d` or `w`), `now`, `today` or `yesterday`, each read once against the time the command starts;
both ends are included. Relative times are for these read filters only: a command that changes
something takes an exact time. `--grep` is a regular expression searched in each command's
line (and, with `--output`, its kept screen output),
case-insensitive unless it has a capital letter, as journalctl's. The header says what was
chosen (`the last 2 of 2 commands since 09:00 UTC`); none chosen prints `no command since 09:00
UTC in <path>`. A time or a pattern it cannot read is a usage error (exit 2) that gives the forms.

## Crash files

A bug in dfr (an unexpected internal error) leaves its traceback in a file of its own, without
`--debug` and without running the command again: `/var/log/dsql-fallback-replicator/crash/`,
named by the minute in UTC and the command (`20261209-0412-rollback.txt`, `…-admin-resync.txt`,
`…-run.txt`; `-2` when the name is taken). The error names it on a `trace:` line under `why:`,
and never asks for the command to be run again:

```
error: unexpected internal error: a bug in dfr
  why: KeyError: 'shard_id'
       at cli/cutback_cmd.py:1188 in _apply
  trace: /var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt

  next: do not run it again to get the trace; see where it stands first:
    dfr rollback --dry-run
  then: attach the trace file and what this prints to a GitHub issue:
    dfr --version --verbose
```

A path too long for the line goes alone on the line under `trace:`.

A write command first asks you to see where it stands (`dfr`, or `dfr rollback --dry-run` after a
rollback); a read-only command has only the last step. To report the bug, attach that file and
what `dfr --version --verbose` prints to a GitHub issue. The activity log line of the command names the
file too (`trace: …`), and so do the `--json` error document (`error.detail`: `trace: <path>`,
first), `run`'s `run stopped after a fatal error` event (the field `trace`) and its SNS
notification (a `trace:` line). A child of `dfr start` or `dfr teardown` writes its own, which
the screen shows under the step that stopped.

A bug exits 1, as a runtime error, but for the commands whose 1 is an answer: `verify`, the
rollback's dry run, `status` and `dfr` alone exit 3, so a script never reads a bug as a difference,
a refusal or DEGRADED ([exit codes](#exit-codes)).

`dfr --version --verbose` (or `dfr version -v`) prints the build's line, then what a report
needs to tell one host from another, from local files and programs only (no AWS call, no
database, no network; each client asked for its version for at most 2 seconds):

```
dsql-fallback-replicator 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)
  python    3.11.9
  platform  Linux 6.1.115-126.197.amzn2023.aarch64 aarch64
  psql      16.4
  mysql     mariadb 10.11.9
  tools     this host's 5; 5 for the admin shell (05:01 UTC)
  docs      /opt/dsql-fallback-replicator/docs
  wrapper   /usr/local/bin/dfr: as installed
  unit      dsql-fallback-replicator.service: as installed
```

`psql` and `mysql` say `not installed (dfr shell needs it)` or `did not answer in 2s`. `tools`
is the version of the admin shell's tools this host prints, then the one the activity log says a
preparation or `dfr setup tools` block last printed for the admin shell, with when (`older` for
one printed before the number was recorded; `none for the admin shell yet`): the host cannot see
whether it was pasted. `wrapper` and `unit` compare the
files with the sha256 that `install.sh` recorded when it installed them
(`/opt/dsql-fallback-replicator/install.sha256`): `as installed`, `changed since the install`,
`missing`, or `not recorded (installed before this version)`; the unit adds its drop-ins
(`; drop-ins: override.conf`). A plain `dfr --version` prints the first line only, as before.

Each file starts with the line "dfr crash report", then the time, the version (as
`dfr --version`), the command as the activity log writes it, who ran it (pid and uid), Python, the
OS and the configuration file, then the traceback. Everything in it is masked as in every message
(passwords, a DSN's password, `--set` values, SQL given with `-c`). It is mode 0640, owned by
dfr:dfr (root gives it to dfr), at most 256 KiB (the middle is cut, and the file says how much),
and a line longer than 4,096 characters keeps its first 1,024. The newest 20 are kept; an older
one goes when a new one is written. Only the tool's own files go: a file of another name, or that
does not start with that line, a symlink, and anything else in the directory stay. A read-only
command writes its crash file too.

**Reading one.** The directory (0750) and the files (0640) are dfr's, and an operator (ssm-user)
is not in group dfr, so `cat <path>` as yourself says Permission denied: read it as root, with the
path the `trace:` line names, and list the newest first to find one:

```bash
sudo ls -lt /var/log/dsql-fallback-replicator/crash/
sudo cat /var/log/dsql-fallback-replicator/crash/20261209-0412-rollback.txt
```

The modes stay as they are: the file holds a stack, masked, and is the service user's. A
read-only command that refused a write and went on (its end note, [read-only and write
commands](#read-only-and-write-commands)) writes one too: the refusals and the tool's line that
reached each, `…-status.txt`.

Where the file cannot be written (a workstation without `/var/log/dsql-fallback-replicator`, no
permission), the trace line says why, `trace: not written (…); it follows below`, and the masked
report follows the error on standard error: attach that instead. `--debug` still prints the
traceback after the error.

## Debug lines

`--debug` (any command, any place among its words) and `DFR_DEBUG=1` (the environment; the
wrapper passes it through `sudo` by name, as it does `NO_COLOR`) print, besides a stack trace for
an unexpected error, one line on standard error per AWS and database call: what was called, the
host, the address this host resolved it to (`private`: a VPC endpoint or the VPC itself;
`public`: the internet, through a NAT gateway), the attempt, AWS's status or error code, and how
long it took. They answer which endpoint did not answer, when an error says `out of reach`:

```
debug: these lines name hosts and addresses: keep them out of public posts
debug: secretsmanager GetSecretValue · secretsmanager.ap-northeast-2.amazonaws.com 52.95.1.10 (public) · attempt 1 · 200 · 88 ms
debug: kinesis ListShards · kinesis.ap-northeast-2.amazonaws.com 10.0.12.34 (private) · attempt 2 · ThrottlingException · 41 ms
debug: connect postgresql · orders-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com:5432 10.0.3.21 (private) · attempt 1 · failed: timed out · 10.0 s
```

The first line is the warning, once a command. A line never holds a call's parameters, its body,
a SQL text, a user name or a password: a database connect's failure is a word (`timed out`,
`refused`, `does not resolve`, `login refused`, `TLS`), never the driver's message. The lines are
not kept in the [activity log](#activity-log), and they are exempt from the 76 columns: a host
is as wide as it is. A connect that fails its login says `attempt 1`, then `attempt 2` after the
secret is read again. While they go to a terminal, no line is rewritten in place: no live line
(verify's, a wait's) is drawn, and `status --watch` adds each refresh below the last, so that a
debug line is never written over.

For `run` (the service), set `DFR_DEBUG=1` in the unit: the editor opens a drop-in, where you
write `[Service]` and, under it, `Environment=DFR_DEBUG=1`:

```bash
sudo systemctl edit dsql-fallback-replicator
```

It applies from the next start: `dfr stop`, then `dfr start`. Remove the two lines the same way
when done, and stop and start it again.

`run` (and its verification process) then writes only the calls that failed, each as one journal
record `call failed` (level warning) with the fields `service`, `operation`, `host`, `address`,
`scope`, `attempt`, `status` and `ms` (`dfr logs --errors` leaves them out: they are warnings;
`dfr logs --grep 'call failed'` finds them), and nothing for a call that succeeded: its Kinesis
reads are several a second. The instance metadata calls dfr makes to learn its own instance are
not traced.

## Commands in progress

A rollback (its terminal flow and `--apply`, not the dry run), a resync that may write (in a terminal, `--yes`, or
its background unit) and a teardown's host part are **in progress** from the moment they may change the target to
their end. Each holds a session lock of its kind on its own connection to the target, which never waits and ends
with its session (a process that is killed loses it), and writes in `_dfr_meta.status_cache` who runs it, where,
since when and its phase; the phases up to the question come before any change.

| Starting | refused while |
|---|---|
| `dfr rollback` (in a terminal), `rollback --apply` | another rollback, a teardown |
| a resync that may write, at its start and again right before it records its run | a rollback, a teardown, another resync |
| `dfr teardown` (it may change something: in a terminal, or `--yes`), before its question | a rollback, another teardown |
| `dfr admin state reset`, before its preview and again after its word | a rollback, a teardown |
| `dfr admin state drop`, before its preview and again after its word | a rollback |

The dry run, `status`, `dfr` and every read take no lock and are never refused; no command waits
behind another (a rollback never waits behind a resync: its checks find the resync). The other
write verbs are not in the matrix and keep their own guards: `admin dlq replay` and `purge`,
`checkpoint reset` and `replay`, `transactions ack`, `mapping refresh` and `state unfreeze` are
not refused by a command in progress; `state reset` and `drop` run only with run stopped, and
are refused besides as the table says (a teardown's own drop runs under the teardown's lock).

A refusal exits 1 and changes nothing: `rollback refused: dfr rollback by alice is in progress
(since 14:31 UTC, at its questions); nothing changed`, why (`one rollback at a time: alice's holds
the rollback lock (pid 4242 on ip-10-0-1-5)`), then the way out with `dfr status`. A holder at
its question has changed nothing and keeps its lock until its process ends, however long its
question waits (a terminal left open, a lost session): `next: it waits for an answer and has
changed nothing: ask alice to answer it or press Ctrl-C in its terminal, or stop pid 4242 on
ip-10-0-1-5 once you know it was left there (its lock ends with it); then see where it stands`.
A later phase changes things: `next: let it finish; see when it ends (it changes nothing)`. A
teardown's refusal reads the same (`teardown refused: …; nothing changed`), with `then: once it
has finished, take the host part down` and `dfr teardown`. A resync names the other resync as
before (`a resync is running already (started 14:20 UTC by bob, reloading, pid 4242 on
ip-10-0-1-5)`).

**Ending a holder left at its question.** Ask whoever started it (the row names them) to answer
or press Ctrl-C there. When that is not possible, first make sure it is the one left there: on
the host the row names, `ps -o pid,etime,args -p 4242` shows the process and how long it has
run. Then end it, `sudo kill 4242` (a terminal's `dfr rollback` or `dfr teardown` at its
question has changed nothing; Ctrl-C and SIGTERM end it the same way). Its lock ends with its
connection, and the row reads as left over, `it was at its questions and changed nothing`.
Never stop a holder past its question (`rolling back`, `stopping run`, `dropping _dfr_meta`):
let it finish, and read what it left.

A teardown's lock is held by a child it starts as dfr; when the child cannot take it the teardown is refused
(`teardown refused: the teardown lock could not be taken; nothing changed`), but a target that does not answer goes
on and says so (`! the teardown lock was not taken (…): a rollback started now is not refused`), and one with no
current `_dfr_meta` has nothing to guard and goes on without it.

`dfr` and `dfr status` show each command in progress under the verdict, with what it refuses
until it ends (`· in progress  dfr rollback by alice since 14:31 UTC, at its questions; a
rollback, resync or teardown is refused until it ends`; `status --verbose`: an `In progress`
row); the resync's is left out while the `Resync` row shows it running. When `dfr`'s next step
is one the command in progress would refuse, `next:` is that way out with `dfr status`, and the
step follows under `then: once it has finished, …`; the headline and the exit code stay. The
rollback's dry run (and `rollback --json` without `--apply`) shows each as an info item with the
way out, and its document has status's optional `in_progress`. A lock held whose row is not
written yet reads `· in progress  dfr teardown (its details are not written yet)`. A row whose
lock is gone is **left over**: its process ended without taking it away (killed, or its host
lost). It blocks nothing, shows for a day after its start, and says whether it changed anything
(`! left over    dfr rollback by alice (13:32 UTC) ended without finishing; it was at its
questions and changed nothing`, or `…; it was reloading and may have changed something (this
screen shows what is left)`), stays in the JSON (`in_progress`, with `stale: true`), and the
next command of that kind replaces it; look at what that command left (for a resync, `status`
names its unfinished tables). A resync is running exactly while its lock is held; one an older
version recorded is judged by its unit, else by rows that moved in the last five minutes.

Like the migration lock, the locks need a session-mode connection: a transaction-mode pooler
(PgBouncer in transaction mode, RDS Proxy pinning off) between the host and the target hands the
lock's session to another client, and the row then reads as left over while the command runs.
Connect the host to the target directly, as the preparation does.

## SQL shells

`dfr shell target` opens psql (or the MariaDB or MySQL client on a MySQL target) on the target
as the replicator connects: its host, port and database, `target.admin_credentials` when set and
else `target.credentials` (the secret, the env file or an IAM token), and `target.tls` with its
CA bundle. `dfr shell dsql` opens psql on Aurora DSQL as `source.database_role` with an IAM
token, always verify-full. Arguments go to the client (`dfr shell dsql -c 'SELECT 1'`), and so
does a file on standard input (`dfr shell target < file.sql`). `-c` works on a MySQL target too:
the shell passes it to mysql as `-e` (mysql's own `-c` is `--comments`). mysql takes one `-e`,
so give several statements in one `-c`: `dfr shell target -c 'SELECT 1; SELECT 2'`. Ctrl-C goes
to the client, not to dfr: it cancels the running query, and the shell goes on.

Without `--write` both shells are read-only: the client is opened with read-only session settings,
and psql always with `-X` (no `~/.psqlrc` changes the session first):

| Shell | What it is opened with | What it covers |
|---|---|---|
| `dfr shell target`, PostgreSQL | `PGOPTIONS` with `-c default_transaction_read_only=on` | every transaction of the session, in every input mode (`-c`, `-f`, standard input, a terminal); the server refuses a write |
| `dfr shell target`, MySQL | `--init-command=SET SESSION TRANSACTION READ ONLY`; an `--init-command` of your own is refused (the client keeps only the last one) | every transaction of the session, DDL included |
| `dfr shell dsql` | Aurora DSQL has no read-only session setting, so `-c`, `-f` and standard input run inside `BEGIN READ ONLY` … `ROLLBACK` (`-1` is refused: it would commit) | `-c`, `-f` and standard input, as one read-only transaction (DSQL's 5-minute transaction limit applies). **In a terminal nothing guards it**: its banner says so first |

The banner on standard error says first whether the session is read-only, as whom on which host
with which TLS, then what guards it and the command to write; a DSQL terminal, which has nothing
to lift, shows `dfr shell dsql -c 'SELECT 1'` instead, the way to read inside `BEGIN READ ONLY`.
**The settings guard against mistakes; they are not a security
boundary**: a deliberate `SET default_transaction_read_only = off` (or `SET SESSION TRANSACTION
READ WRITE`, a `COMMIT` in DSQL's wrapped input, a client escape such as `\!` or `system`) can
still write, or act on the host as `dfr`. To write on purpose, open it with `--write` right after
`target` or `dsql` (a `--write` after the client's words is refused). It shows the banner of a
write and asks `Type yes to open it read-write`, or with `-c` the statement and `Type yes to run
it`; `--yes` skips that, and without a terminal and without `--yes` it is refused (exit 2). To
create a table or column (step 1 of [(c)](#c-adding-and-excluding-tables)), or to change data,
a session:

```bash
dfr shell target --write
```

or one statement (each asks, so each is a block of its own):

```bash
dfr shell target --write -c "ALTER TABLE app.orders ADD COLUMN note text"
```

```bash
dfr shell dsql --write -c "CREATE INDEX ASYNC orders_id ON app.orders (id)"
```

The target is the replicator's: a write to a replicated table is overwritten by the next change
from DSQL, or holds replication up. A write in DSQL is the application's data and replicates like
it. A command this tool prints for the DSQL shell that writes (the resync's optional index)
carries `--write`.

An IAM token is checked when the client connects, and again when it reconnects. The DSQL shell's
token lasts an hour, and Aurora DSQL ends a connection after an hour; a target token
(`iam_auth`) lasts 15 minutes. When the client cannot reconnect after that, leave it and run
`dfr shell dsql` (or `dfr shell target`) again.

The client gets a small environment of its own (`PATH`, `HOME`, the locale, `TERM`, `PAGER`,
`LESS`), not the variables of the env file. The password reaches it in that environment, never on
its command line. It keeps no history (`PSQL_HISTORY` and `MYSQL_HISTFILE` are `/dev/null`). The
activity log records the command line, so SQL given with `-c` or `-e` is in it; a password literal
in `PASSWORD '...'` or `IDENTIFIED BY '...'` is masked there (sudo's own log still has the whole
line). On a MySQL target the shell runs `mariadb` when it exists, else `mysql`, and gives it the
TLS options of its kind: MariaDB's `--ssl-ca` and `--ssl-verify-server-cert`, or Oracle MySQL's
`--ssl-mode`.

`install.sh` installs psql (`postgresql17`, or `postgresql16` where 17 is not available) unless
given `--no-sql-clients`, and the MariaDB client (`mariadb1011`) with `--with-mysql-client`. For a
MySQL target, `dfr configure` prints the install command. A client missing later says what to
run, for example (psql's tries `postgresql16` when the release has no `postgresql17`):

```bash
sudo dnf install -y postgresql17 || sudo dnf install -y postgresql16
sudo dnf install -y mariadb1011
```

## Exit codes

| Code | Commands | Meaning | systemd shows (`run`) |
|---|---|---|---|
| 0 | all | success; a word not typed at the question (`nothing changed: yes was not typed`) | - |
| 1 | all | runtime error; for the admin shell's scripts, a need list (`clone created; N items need you`, `teardown stopped short; N items need you`): the rest was done; for `run` a fatal error (after `policy.crash_loop_limit` in a row it writes the sentinel). An exit because the target, Kinesis or the AWS API (an endpoint, a VPC endpoint, the instance credentials) was out of reach or throttled the calls is not counted, in run's start checks too | `activating (auto-restart)`: restarted |
| 2 | all | configuration or usage error; without a terminal and without `--yes`, the preview of every write command (`init`, `start`, `stop`, `verify`, `rollback --verify`, `config set`, `run --reset-crash-limit`, `teardown`, every admin write, `./dfr-run` and its teardown script; [read-only and write commands](#read-only-and-write-commands)); `--set` given to a command that changes something; before the clone, `no clone yet` from a command that needs the target ([why run does not start](#why-run-does-not-start)); sudo would not run it for this account (`sudo_refused`, [access and sudo](#access-and-sudo); 3 for `dfr` alone, `status` and `check`, not `run --check`); for `run` also a stop every start would meet again until an operator acts, each in [why run does not start](#why-run-does-not-start) with what to do (not counted toward the restart stop: fix the cause, then `dfr start`) | `failed`, `status=2`: not restarted |
| 3 | `run`, `check`, `run --check`, `run --dry-run`, `init`, `verify`, `teardown`, `status`, `rollback --dry-run`, `dfr` alone, `dfr start` | `run`: the restart stop after repeated crashes, or a sentinel it cannot read ([i](#i-restart-stop-after-repeated-crashes-sentinel)). The others: cannot tell (`check: run cannot tell: …`), the target, Kinesis or DSQL out of reach, throttled or timed out, in `check`, `run --check`, `run --dry-run` (every failure an outage), `init` (only DSQL or AWS items failed after replication started), `verify` (a table could not be compared and none differed), `teardown` (the state store could not be read), `dfr` alone, and `dfr start` before the first start; `status` unavailable or a usage error; sudo would not run `dfr` alone, `status` or `check` (`sudo_refused`, [access and sudo](#access-and-sudo)); and a bug in dfr where 1 is an answer, in `verify`, `rollback --dry-run` (and `rollback` alone where it runs the dry run), `status` and `dfr` alone (`error: unexpected internal error: a bug in dfr`, [crash files](#crash-files)), so that a script never reads a bug as an answer: `check`, `run --check` and `init` keep 1 for a bug, since `dfr start` reads their 3 as cannot tell, which after the first start goes on | `run`: `failed`, `status=3`: not restarted |
| 4 | `run` | replication frozen by `rollback --apply` ([k](#k-rolling-back-to-aurora)) | `inactive (dead)`, `status=4`: not restarted |
| 130 | all | interrupted (Ctrl-C): the screen says whether anything changed | - |
| 129 | a command in a terminal, not `run` | hung up (SIGHUP): the terminal went away (a Session Manager tab or an SSH connection closed); its activity line says `hung up (SIGHUP)` | - |
| 143 | a command in a terminal, not `run` | terminated (SIGTERM, a `kill`): the screen and its activity line say `terminated (SIGTERM)` | - |

The `--help` of `status`, `check`, `verify`, `rollback` and `start` ends with its exit codes, and
`dfr admin --help` sums up this table. What the help does not say: `config set` exits 1 when a later layer
overrides a value it wrote, and `dfr shell target` and `dfr shell dsql` exit with the client's code, or 2 when
they refused before the client started.

An error ends with what to do: `next:` and the commands, each on a line of its own, as on every
screen ([how to read a screen](#how-to-read-a-screen)). With `--json` the error is a JSON document on standard
output (its `commands` included, and `error.code` when a table here explains it: [JSON
documents](#json-documents)) and the text on standard error. A bug in dfr asks for the trace file
and what `dfr --version --verbose` prints ([crash files](#crash-files)). In the journal, `run`'s errors
carry priority 3: `dfr logs --errors` lists only them.

A mistyped command (exit 2) gets one command under `next:` and the other close words in `why:`,
each that changes something marked; nothing ever runs in its place:

```
$ dfr stat
error: unknown command stat
  why: also close: admin state (changes something), start
       (changes something)

  next: did you mean:
    dfr status
```

The order: a command the typed word begins, then the read-only commands, then the closest. A
command that changes something comes as `did you mean (it changes something; it asks first):`
(`stopp` gives `dfr stop`), and a destructive one, or one that needs a value, as its `--help` with
`see what it changes before you run it:` (`teardwon` gives `dfr teardown --help`). An admin
action matches on its last word: `unfreeze` gives `dfr admin state unfreeze --help`, and `reset`,
an action of two admin groups, names both and gives `dfr admin --help`; a word that only comes
close says so (`freeze`: `why: the closest word is unfreeze, which is under admin state: lift
the rollback freeze`; the freeze itself is made by `dfr rollback`). A top-level command typed
under admin says `init is not under admin`, with `dfr init`. `dryrun` gives `dfr rollback --dry-run`
and names `dfr run --dry-run` in `why:` (off the host both after the file typed). `cutback` and
`snapshot` stay unmapped (D106): they give `dfr --help`. `admin` and `admin state` typed alone
list their groups or their actions. A mistyped
option keeps the usage error and adds `why: a similar option exists: --verbose`.

An AWS error is told in short: what the host may not do or cannot find, the role, the action and
the resource by name (`role dfr-host lacks kinesis:DescribeStreamSummary: no policy of the role
allows it`), and the script that fixes it, with its command: the preparation for the Kinesis
stream and the CDC streams (`kms:Decrypt` on the stream's key too), the clone's script for the
target's secret. The secret's KMS key that refuses, an explicit deny or a permissions boundary is
said as such, for your AWS administrator: none of the scripts changes those. Expired or refused
credentials say to renew them; an AWS failure on its side (HTTP 5xx) and throttling say to wait a
minute. AWS's whole answer is shown with `--verbose` (`detail:`), and `--json` keeps it in the
error's optional `detail` key.

Ctrl-C ends a command with exit 130 and says whether anything changed: `stopped (Ctrl-C):
nothing changed (it only reads)` for a read-only command, `stopped (Ctrl-C) at the question:
nothing changed` before the word was typed (`at the questions: nothing was written` in
configure; `stopped (Ctrl-C) at the checks: nothing changed` at a rollback's checks and during
`rollback --wait`), else `stopped (Ctrl-C) while dfr <command> ran: it may have changed
something` with `dfr`, which says where it stands.

A command run from a terminal ends the same way on SIGHUP (the terminal went away: a Session
Manager tab or an SSH connection closed) and on SIGTERM (a `kill`), with the exit a shell
reports for them, 129 and 143. Its line in the [activity log](#activity-log) says `hung up
(SIGHUP)` or `terminated (SIGTERM)`, and one record goes to the journal: `sudo journalctl -t dfr`
shows it, the command's words, then `hung up (SIGHUP) after 41.2s`. The words dfr ends a command
with name the signal (`terminated (SIGTERM): nothing changed (it only reads)`; on SIGHUP nothing
reaches the screen, which is gone). A command that reports its own stop keeps its words, as after
Ctrl-C: a foreground `admin resync` says `interrupted: 3 of 8 tables done`, and `status --watch`
ends without a word; their exit, activity line and journal record still name the signal. A
command that may have changed something says so as after Ctrl-C: run `dfr`, which says where it
stands. While it stops, a second SIGTERM ends it at once (a `kill` again, for a stop that does
not end). A command started with SIGHUP ignored (`nohup dfr ...`) keeps it ignored and runs to
its end. `run` keeps its own graceful stop on SIGTERM (as `systemctl stop` sends it), and a
command without a terminal (a script, a background resync's unit) ends at once, as before; so do
the commands `dfr start` runs for itself, which write no record of their own.

A Kinesis failure in any command (an admin command, `run` giving up at start) exits 1 with
`Kinesis stream <name> is out of reach (<call>)` and what to check: this host's
network path to Kinesis (a VPC endpoint or NAT) and its instance role; `Kinesis stream <name> is
limiting the calls (<call>)` says to wait a minute, and so does `Kinesis stream <name> failed on
AWS's side (<call>)` (an HTTP 5xx or a server-side code: run it again then). A denial comes as `this host may not read
Kinesis stream <name>` with the preparation. Only `run` adds that systemd
restarts it without counting the outage. `Kinesis stream <name> was not found` means
`source.kinesis_stream_arn` is wrong or the stream was replaced: it prints the reset and `admin
resync` of [f](#f-cdc-stream-failed).

### How to read a screen

- The marks: `✓` passed, `!` needs a look (change it, or accept it on purpose), `✗` blocks, `·` a note. By default
  only `✗`, `!` and the notes that carry a command are shown; `--verbose` shows the passed checks and the facts too,
  and `--json` everything.
- What to do follows `→`, and each command stands on a line of its own at an indent of 4, so that a triple-click
  copies a line that runs.
- A block of 2 or more lines to copy stands between `-- copy from here: <n> lines` and `-- to here`: copy the lines
  between them. A command that reads the terminal (a question, a pager, a SQL session, `status --watch`) is the
  last line of its block; what follows it is a block of its own under `then:`.
- `next:` says what to do now. A command for the other machine carries `[host]` (the replicator host) or
  `[admin shell]` (the shell with admin credentials) after the label. A screen with nothing to run ends in a
  closing sentence instead (`taken down: both parts are done; nothing is left to do`).
- `More:` comes last: what shows the rest (`More: dfr check --verbose (29 checks passed)`), or where to go next.
- A command that changes something shows what it changes first and, in a terminal, asks for a word
  ([read-only and write commands](#read-only-and-write-commands)); a command printed for you never carries `--yes`.
- A screen cites a section by its title, `(runbook, Verification)` or `(getting started, Create the clone)`, and
  `dfr help` with the title shows it on the host (`dfr help Verification`). `NO_COLOR`, `--no-color` or `TERM=dumb`
  turn the colors off.

## JSON documents

`--json` is listed in the help of every command that takes it: one JSON document on standard
output and nothing else there (the text of an error goes to standard error, as without it). A
script reads the document's keys, never the screen's words.

- **The header.** A report (`dfr` alone, `check`, `init`, `verify`, `rollback`, `run --check`,
  `run --dry-run`, `admin resync`, `dfr config`, a preview before the word is typed) and an error
  document carry `schema_version`, `generated_at` (UTC, ISO 8601), `replicator_version`,
  `replicator_build` (the build's commit, null when it is not known), `command`, `config` (the
  configuration's file, null without one) and `exit_code`; a report adds `ok`, `verdict`, `items`,
  `facts`, `next` and the command's own `data`. `dfr status --json` has a document of its own:
  the same `schema_version`, `generated_at`, `config`, `replicator_version`, `replicator_build`
  and `exit_code`, then `verdict`, `headline`, `reasons` (each `code` one of the [status
  reasons](#status-reasons)) and the state it read.
- **`schema_version`** goes up when a key is removed or renamed or its meaning changes; a key
  added leaves it as it is, so a reader ignores the keys it does not know. An optional key is
  absent, never null: `error.detail`, `error.code`, `then`, `in_progress`, and status's
  `verify.round_eta_seconds` and `resync.eta_seconds` ([time left](#reading-status)).
- **The error document.** A command that ends in an error writes the header, `"ok": false` and
  `error`: `what`, `why`, `note`, `commands`, `kind` (`config`, `unavailable`, `refused`,
  `runtime` or `internal`), and two optional keys. `detail` is AWS's whole answer (a bug's
  `trace: <path>` first). `code` is the error's stable word when a table of this runbook explains
  it (`kinesis_unreachable`, `kinesis_missing`, `no_clone`: [why run does not
  start](#why-run-does-not-start), [status reasons](#status-reasons)); an error that no table
  explains has none. A script tells errors apart by `error.code` and `exit_code`.
- **`dfr status --watch --json`** writes one document a refresh, each on one line (NDJSON), until
  Ctrl-C.
- **Commands for a script.** Each command in `next.commands` (and `error.commands`) has `text`
  and `where` (`host` or `admin shell`). Where a script must not be asked, it is the form with
  `--yes`, marked `"confirmed": true`; the screen shows the form that asks.
- **Documents of their own.** The listings (`admin checkpoint`, `admin dlq`, `admin
  transactions`, `dfr status --tables`) and what `admin checkpoint replay` and `admin dlq replay`
  did are the command's own keys with `"schema_version": 1` and no other header key (`admin
  transactions` names it `version`); their previews, before the word is typed, are reports.
- **No document.** start, stop, teardown, logs, shell, configure, setup, config set, config
  set-password, admin mapping export, admin dlq purge, admin state unfreeze, admin state reset,
  admin state drop and admin transactions ack take no `--json`: each prints its own steps or
  hands the terminal to another program, and its exit code is the one to read
  ([exit codes](#exit-codes)).

## Status reasons

| Reason code | Verdict | Section |
|---|---|---|
| `frozen` | FROZEN | [(k) rolling back to Aurora](#k-rolling-back-to-aurora), [returning to DSQL](#returning-to-dsql-after-a-rollback) |
| `cutback_unfinished` | FROZEN | [(k) rolling back to Aurora](#k-rolling-back-to-aurora), step 4: run `dfr rollback` again (it shows what is left, then asks) |
| `process_down` | BROKEN | [(d) run is not running](#d-run-is-not-running-process_down) |
| `starting` | DEGRADED | [stale status](#stale-status): run has not judged replication yet |
| `sentinel` | BROKEN | [(i) restart stop after repeated crashes](#i-restart-stop-after-repeated-crashes-sentinel) |
| `stream_failed` | BROKEN | [(f) CDC stream FAILED](#f-cdc-stream-failed) |
| `incomplete_tx` | BROKEN | [incomplete transactions](#incomplete-transactions) |
| `dlq_threshold`, `dlq_pending` | BROKEN, DEGRADED | [(h) dead letters](#h-dead-letters) |
| `canary_stalled` | BROKEN | [changes not flowing](#changes-not-flowing-canary_stalled) |
| `record_balance` | BROKEN | [record balance](#record-balance) |
| `infeasible` | BROKEN | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `headroom_expired` | BROKEN | [(g) Kinesis retention exceeded](#g-kinesis-retention-exceeded) |
| `headroom_critical`, `headroom_low` | BROKEN, DEGRADED | [(e) long target outage](#e-long-target-outage) |
| `baseline_not_loaded` | BROKEN | [reloading tables](#reloading-tables-admin-resync): load the tables (`baseline.mode: snapshot`) |
| `resync_running`, `resync_unfinished` | DEGRADED, BROKEN | [reloading tables](#reloading-tables-admin-resync) |
| `resync_required` | BROKEN | [returning to DSQL](#returning-to-dsql-after-a-rollback) |
| `target_changed`, `target_unsure` | BROKEN, DEGRADED | [why run does not start](#why-run-does-not-start): `dfr config target.host` |
| `canary_lag` | DEGRADED | [lag](#lag-canary_lag) |
| `canary_writer`, `canary_unmeasured` | DEGRADED | [canary writer](#canary-writer) |
| `shard_behind` | DEGRADED | [lag](#lag-canary_lag) |
| `hold` | DEGRADED | [holds](#holds) |
| `unmapped_new`, `columns_not_replicated` | DEGRADED | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `new_tables` | `!` in `dfr init` and `dfr admin mapping refresh`: new DSQL tables the target does not have (status: `unmapped_new`) | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `table_warnings` | note (READY) | [(c) adding and excluding tables](#c-adding-and-excluding-tables) |
| `stream_impaired` | DEGRADED | [CDC stream IMPAIRED](#cdc-stream-impaired) |
| `verify_mismatch`, `verify_stale`, `verify_failing`, `verify_incomplete` | DEGRADED | [verification](#verification) |
| `verify_down` | DEGRADED | [verification](#verification): continuous verification is not running |
| `config_not_applied` | note (READY) | [configuration files](#configuration-files-configd): `dfr start` checks the change and restarts `run` |
| `dry_run_overdue` | note (READY) | [(l) rollback dry run](#l-rollback-dry-run): no rollback dry run for 30 days: `dfr rollback --dry-run` |
| `lww_anomaly` | DEGRADED | [LWW skip ratio](#lww-skip-ratio) |
| `inactive_slots` | DEGRADED | [inactive replication slots](#inactive-replication-slots) |
| `status_stale` | DEGRADED | [stale status](#stale-status) |
| `sudo_refused` | UNAVAILABLE (exit 3; an error, not a verdict: `--json` writes the error document) | [access and sudo](#access-and-sudo): sudo would not run `dfr status` for this account |
| none: `not yet: …` (`--json`: an error document, exit 3) | UNAVAILABLE | [why run does not start](#why-run-does-not-start): the AWS preparation, the clone (with `target.existing`, the access: `no_access`), or `dfr start` comes first. After a teardown or a state drop (`no clone: a teardown is recorded on this host`, `no replication state: …`): `dfr` says what follows. Once both parts of the teardown are done and the configuration was installed again since, the preparation, as on a new host ([(m) taking the fallback down](#m-taking-the-fallback-down)) |

---

## Preparation

### (a) Infrastructure

Before you start:

- The replicator host is an EC2 instance with an instance role, and a Session Manager managed node
  (the SSM agent running, `AmazonSSMManagedInstanceCore` or the same permissions on its role, a
  path to the SSM endpoints): the admin shell gets every script from it through Session Manager.
- Idle limits: AWS CloudShell ends a session after about 20 to 30 minutes without keyboard or
  pointer activity, and Session Manager (a session on the host) after its idle session timeout
  (20 minutes by default, set in Session Manager's preferences). During a long script, move the
  pointer in the window now and then, never type: a key may answer the script's question. A
  script cut off so continues from where it stopped when you run the same line again in the same
  Region (CloudShell's `~/dfr-setup`, with the tools, is that Region's). For a long command on the
  host (a resync, a long `dfr start`), run it in tmux on the host (`sudo dnf install -y tmux`,
  then `tmux`, and `tmux attach` after a cut session); `dfr verify` estimated past 15 minutes
  says so before it asks (`! about 25m for 9.0 M rows: a closed Session Manager tab stops it; run
  it inside tmux, which this starts (runbook, Infrastructure):` and `sudo dnf install -y tmux &&
  tmux`: answer no, run that, then `dfr verify` again inside it). Raising Session Manager's idle session
  timeout (up to 60 minutes) for the cut over day works too, but that preference covers every
  Session Manager session in the account and Region, not only yours: ask whoever owns it, and set
  it back after the cut over.
- The admin shell (AWS CloudShell, or a workstation with admin credentials) needs the actions its
  scripts call, and the host never gets them:
  [getting started, Part A. Before you begin](getting-started.md#part-a-before-you-begin) lists
  them, and `dfr setup admin-policy` on the host prints them as one IAM policy for this deployment
  ([the admin shell's policy](#the-admin-shells-policy)).

1. Install the replicator on the EC2 instance (Python 3.11 or later). Size it with one vCPU
   more than the workers need: the continuous verification runs in a second process
   ([verification](#verification)). From a checkout of the repository on the instance,
   `deploy/install.sh` installs python3.11 if missing (dnf), creates the service user `dfr` and
   its home `/var/lib/dsql-fallback-replicator` (the unit's state directory), installs the
   dependencies of `requirements.lock.txt` and the build backend of `requirements.build.txt` with
   their hashes, builds and installs the replicator into `/opt/dsql-fallback-replicator`, and
   installs the runbook and both getting-started guides into `/opt/dsql-fallback-replicator/docs`
   (`dfr --help` ends with that directory), `deploy/dfr` as `/usr/local/bin/dfr` and the systemd
   unit (step 4). Last, the SQL clients of [SQL shells](#sql-shells): psql by default, the
   MariaDB client with `--with-mysql-client` (for a MySQL target), none with `--no-sql-clients`.
   It prints one line per step that installs packages (pip, dnf), the verdict (`installed:`,
   `reinstalled, the same build:`, `reinstalled:` when no clean commit says so, or
   `upgraded: <old>` then `→ <new>`, `downgraded:` or `changed to another build:`, each naming the
   build's commit; [j](#j-upgrading-the-replicator), step 2) and `next:`. After an upgrade it says
   under the verdict when this build migrates `_dfr_meta` on the target (one way) or cannot tell;
   nothing when the schema stays. A client dnf
   cannot install is a warning with the command to run later, then dnf's own lines, not a failed
   install. A failure of any other step ends with `install.sh stopped at <step>: <why>; nothing
   was started`, then `next:` with the fix, if there is one, and the command to run it again. It
   writes no configuration and starts nothing:

   ```bash
   sudo dnf install -y git
   git clone https://github.com/awslabs/dsql-fallback-replicator.git ~/dfr
   ```

   then:

   ```bash
   sudo sh ~/dfr/deploy/install.sh
   ```

   Once the repository has release tags (`git -C ~/dfr tag -l 'v*'`), install with `git clone
   --branch vX.Y.Z <repository> ~/dfr` and upgrade with `git -C ~/dfr fetch --tags && git -C
   ~/dfr checkout vX.Y.Z`: that is how a release is pinned. Until then the checkout above is the
   default branch's newest commit, and `install.sh`'s verdict names its build
   ([j](#j-upgrading-the-replicator)).

   A host that reaches neither the repository nor PyPI installs from a bundle built where they are
   reachable (with [uv](https://docs.astral.sh/uv/)) and copied over. `install.sh` installs the
   wheel in `dist/` when there is one, after checking `SHA256SUMS`; the dependencies still come
   from `requirements.lock.txt`, so give pip a mirror (`sudo PIP_INDEX_URL=<mirror> sh deploy/install.sh`):

   ```bash
   uv build
   shasum -a 256 dist/dsql_fallback_replicator-*.whl requirements.lock.txt > SHA256SUMS
   tar czf dfr-bundle.tgz dist/dsql_fallback_replicator-*.whl requirements.lock.txt SHA256SUMS \
     docs/runbook.md docs/getting-started.md docs/getting-started.ko.md deploy/ \
     examples/config.yaml
   ```

   A host that does not reach the Amazon Linux repositories either runs `install.sh` with
   `--no-sql-clients`: dnf would wait for them before the warning.

2. Write the configuration: `dfr configure` asks for the few values it cannot find (on the host,
   the Region and account come from the instance metadata), shows the file it would write and
   asks for `yes` (`no` stops; another answer is asked again), then writes it as
   `/etc/dsql-fallback-replicator/config.yaml` (root:dfr 0640; never over an existing file; nothing
   in AWS), and with `password_env` writes the password into the environment
   file too. To start from `examples/config.yaml` instead (the same text as `dfr configure
   --example`), see the end of this step. Five values are
   required: `source.cluster_id`, `source.kinesis_stream_arn`, `target.engine`, `target.host`
   (the cluster writer endpoint) and `target.credentials` (prefer `secret_arn`; the secret holds
   `username` and `password`; without Secrets Manager see [the three options](#database-accounts)).
   `source.cdc_stream_id` may be left out: init finds the CDC stream of `cluster_id` that
   delivers to `kinesis_stream_arn` (`dsql:ListStreams`) and records it, and `run` uses the one
   recorded (it does not ask DSQL, so it starts while DSQL is down). `target.clone_of`, the
   original cluster, lets `dfr setup clone` clone it with its subnet group, security
   groups and instance class; a `target.host` whose first part is `clone_of` (the original's
   endpoint) is refused when the file is read. The `baseline:` section stays commented out:
   `dfr setup clone`'s script writes `baseline.start` and `baseline.cutover_at` on the cut over day
   ([b](#b-start-order-around-the-cut-over), step 4). `mapping.include_schemas` limits
   replication to whole schemas. On Aurora PostgreSQL also set `target.database` (default
   `postgres`) when the tables are in another database: a wrong one still connects, and init's
   `connected to` line names it. Some values do not exist yet, and that is fine: the Kinesis
   stream and the CDC stream are created by step 3, and `target.host`, the clone's endpoint,
   does not answer before the clone exists: `dfr configure` makes it from the original's endpoint
   and the clone's name, and the clone's script writes it again on the cut over day
   ([b](#b-start-order-around-the-cut-over), step 4).

   `configure` ends with what to run next: the admin shell's commands of step 3, filled in (on a
   MySQL target without a client, the install command of [SQL shells](#sql-shells) before them).
   A file written by hand (from `examples/config.yaml`) is checked with the installed drop-ins over
   it, then installed:

   ```bash
   dfr config --file ~/config.yaml
   sudo install -b -m 0640 -o root -g dfr ~/config.yaml /etc/dsql-fallback-replicator/config.yaml
   ```

   Once a configuration is installed, do not edit it to change a value: `dfr config set KEY=VALUE`
   (`KEY+=ITEM`, `KEY-=ITEM`, `KEY=`) shows the change, asks, writes it into a file of the tool's
   own and prints the command that undoes it, and `dfr config KEY` says which file sets a value
   ([configuration files](#configuration-files-configd)). `dfr configure` on a host with an
   installed configuration asks with the installed values as defaults, shows the answers that
   differ as a change of `config.d/90-local.yaml` (and of the environment file's password), and
   writes them after `yes`; `config.yaml` stays as it is.

3. Create the AWS resources, in the admin shell (AWS CloudShell, or a workstation with admin
   credentials; the host has no permission to create them). The first time, the admin shell gets
   the preparation script from the host through Session Manager: `dfr configure` prints the block
   (getting started, Create the AWS resources) with the host's instance id and Region filled in;
   `dfr setup` typed in a terminal on the host prints it in place of the script (the same command
   with `| less` after it shows the script), and on standard error when its output goes to a file
   (`dfr` alone prints it too, while the resources are missing). The block removes an earlier
   `~/dfr-setup/dfr-prepare.sh`, runs `/usr/local/bin/dfr setup --packed` on the host (the script
   gzip -9, then base64) and saves it there unpacked only when `gunzip` unpacked it whole (a shell
   without gunzip says `gunzip is missing: install gzip` first), and stops at its first failure
   (that error, then `nothing ran: no whole script came from the host`, and status 1); its last
   `if` runs the script only when it came whole: it writes the admin shell's two tools from it and
   runs it through `./dfr-run prepare --local`, which shows the script's values and what it
   creates, and asks before it runs it (`prepare.log` keeps its output). Before the host is asked,
   the block asks the AWS CLI for `aws dsql create-stream` (`--generate-cli-skeleton`: no request,
   no credentials); an older CLI, or none, gets `this shell has no aws dsql create-stream:` and
   `install or update the AWS CLI v2, then paste the block again`, then the `nothing ran:` line
   (the stream's and the teardown's blocks ask it too; the clone's calls no `aws dsql`). A host
   older than the block answers `error: unrecognized arguments: --packed`, and nothing is saved:
   copy the block from that host's own output, or upgrade it ([j](#j-upgrading-the-replicator)).
   The script prepares the AWS side only; the clone comes on the cut over day.

   `DFR_TOOLS_ONLY=yes` writes the two small scripts, `~/dfr-setup/dfr-fetch` and
   `~/dfr-setup/dfr-run`, with the host's instance id, the Region and the configuration baked in,
   before any guard or AWS call, and stops there. A new admin shell (another PC or person, or
   CloudShell in another Region: CloudShell keeps `$HOME` for each Region apart and deletes it
   after 120 days without a session there; a CloudShell VPC environment keeps nothing in `$HOME`,
   so never use one for dfr) gets the tools from `dfr setup tools` typed on the host: it prints the
   tools-only block, which writes `dfr-fetch` and `dfr-run` and creates nothing. `dfr setup clone`,
   `dfr setup stream` and `dfr setup teardown` typed on the host print the same block with the
   step at the end of its last `if` (`DFR_TOOLS_ONLY=yes bash dfr-prepare.sh && ./dfr-run clone`):
   it writes the tools, then gets a fresh copy of the script, shows it and asks. Every later
   script is got, shown and run with one command (the form is `prepare`, `clone`, `access`,
   `stream` or `teardown`):

   ```bash
   cd ~/dfr-setup && ./dfr-run clone
   ```

   `./dfr-run <form>` gets `dfr-<form>.sh` from the host through `./dfr-fetch` and runs nothing unless the whole
   script came (the host packs it: a cut or damaged transfer does not unpack, and nothing is saved). It shows the
   script's header, **the values as the run will use them** (each `NAME=<value>`, marked `(set by you)` when the run
   line or the environment gives it; each line pastes in front of `./dfr-run` as it is) and what it creates, then
   asks `Type yes to run dfr-<form>.sh` (the teardown's script asks its own word, `teardown`); anything else ends it
   with `nothing ran: yes was not typed`. It runs the script under bash, adds its output to `<form>.log` and exits
   with the script's status, else 1 when no whole script came; 2 for the dry run or a name of no form; 130 after
   Ctrl-C. `--local` runs the copy already fetched; `--yes` asks nothing, for a script; without a terminal and
   without `--yes` it shows the values, says `dry run: nothing ran` and exits 2. `./dfr-fetch <form>` alone gets the
   script without running it, to read it first. A value of the script can be given on the run line
   (`cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone`), and `I=…` or `R=…` before it name another
   host or Region. A host outside Session Manager prints the script itself (`dfr setup > dfr-prepare.sh`), copied to
   the admin shell. What the block or `./dfr-run` can print in place of a script, and what to do: the guide's
   [step 3](getting-started.md#step-3-create-the-aws-resources-admin-shell).

   The admin shell runs, with its admin permissions, scripts that the replicator host generates:
   whoever controls root on the host controls what those scripts do. To read a script before it
   runs, get it without running it, read it, then run that copy:
   `cd ~/dfr-setup && ./dfr-fetch clone`, read `~/dfr-setup/dfr-clone.sh`, then
   `cd ~/dfr-setup && ./dfr-run clone --local` (the same for `prepare`, `access`, `stream` and
   `teardown`). The bootstrap block's last `if` runs `dfr-prepare.sh` at once (to write
   `dfr-fetch` and `dfr-run`): to read that one first, paste the block only up to its first `fi`,
   read `~/dfr-setup/dfr-prepare.sh`, then paste the rest of the block (from `if grep`).

   Each script prints one line per step (`✓` done, `·` already there or skipped), in sections one
   blank line apart: its first lines, the steps, `next:` with its run line, and the verdict, its
   last line: `preparation done` only when every step is done. Else a non-zero exit status and
   three last parts: `next:` with what to do (fix the error above; renew this shell's AWS
   credentials when AWS said they expired; fill in a placeholder value, which the run line then
   has in front of `./dfr-run`, quoted; run the preparation first), the run line to paste
   (between copy markers when it wraps to 2 lines), and
   `preparation not done: stopped <where>` (`stopped before anything was created` when it stopped
   before its first AWS step; the `✓` steps above it are done). It is safe to run again:
   after a failure, fix the cause and run it again. A lookup AWS does not answer
   (expired credentials, `AccessDenied`, throttling) is not read as "absent": the script stops
   there with `✗ could not ask AWS about <name> (this step changed nothing):` and AWS's answer
   folded under it. Ctrl-C ends any of them the same way, `stopped (Ctrl-C) <where>`, on the
   screen and in the log; during a wait it is safe, and running it again continues from there.
   `VERBOSE=yes` on the run line shows each `aws` call. Printed on the host,
   the script names the host's instance role in `REPLICATOR_ROLE`; printed elsewhere, give it on
   the run line: while it is a placeholder the script stops without creating anything. It
   creates:
   - a Kinesis data stream in on-demand mode with records up to 10 MiB, at least 168 hours of
     retention ([retention](#downtime-tolerance-and-kinesis-retention)) and encryption at rest
     with the AWS managed key `alias/aws/kinesis` (it holds every change of the cluster; `init`
     warns about a stream without it);
   - the IAM role Aurora DSQL assumes to write CDC records to it, `dfr-dsql-cdc-<h8>`, or the
     role the CDC stream into it already uses; each run writes its trust policy again, so that it
     names this cluster's streams, and refuses a role with any other trust;
   - the CDC stream (`aws dsql create-stream ... --ordering UNORDERED --format JSON`), unless one
     already delivers to the Kinesis stream. It retries for three minutes while `create-stream`
     reports that Aurora DSQL `can't access the specified IAM role` (a new role has not
     propagated yet), then waits until the stream is `ACTIVE` and prints its id. A CDC stream that
     is IMPAIRED stops it ([CDC stream IMPAIRED](#cdc-stream-impaired));
   - the host's base policy `dsql-fallback-replicator-<h8>` ([IAM](#iam-least-privilege)); the
     clone script adds the target policy on the cut over day;
   - for a MySQL target, the clone's parameter group `dfr-<h8>`: the original's settings without
     the binlog's and GTIDs', with `binlog_format` OFF (ROW on RDS for MySQL),
     `log_bin_trust_function_creators=1` (needed to re-create dropped triggers) and a
     `max_allowed_packet` of 64 MiB. On RDS for MySQL, give `PARAMETER_GROUP_FAMILY` (the original
     instance's `mysql8.0` or `mysql8.4`) when the script asks for it.

   The names come from the deployment: `<h8>` is the first 8 hex digits of the SHA-256 of
   `source.kinesis_stream_arn`, so the replicators of one DSQL cluster (up to five) never share a
   role or a policy. The scripts use a name of an earlier version (`dfr-dsql-cdc`,
   `dfr-dsql-cdc-kinesis`, `dsql-fallback-replicator`, `dfr-fallback-target`) when it exists and
   the new one does not. The script's last lines name the next one, for the cut over day
   ([b](#b-start-order-around-the-cut-over), step 4): `cd ~/dfr-setup && ./dfr-run clone`.

   `dfr setup cloudformation` prints the Kinesis stream, the CDC role and the host's base policy
   as a template: save it as the file its header deploys (`dfr setup cloudformation >
   dfr-setup.yaml`), and deploy it with the header's command, as the stack `dfr-setup-<h8>`.
   Create the CDC stream once, with the command of the stack's `CreateCdcStream` output (a second
   run makes a second stream). It stays out of the stack on purpose: `AWS::DSQL::Stream` replaces
   the stream on any change (a full reload for dfr), and dfr's stream script and teardown make and
   delete CDC streams themselves. The Kinesis stream stays when the stack is deleted or replaced
   (`Retain`). The template's parameter takes only a real role name: a placeholder left in, or the
   empty value of a `describe` that failed, is refused before anything is created or changed. A
   stack deployed with an earlier version's template (`dfr-setup`) cannot be updated with this one:
   its resources have new names, and an update would replace the CDC role the CDC stream writes
   with, and the host policy. Deploy this template as a new stack (`dfr-setup-<h8>`, the header's
   command), and delete the old stack only once nothing uses what it made.

   `dfr setup sql` prints the DSQL role the replicator connects as, the canary schema, and the
   two target accounts ([database accounts](#database-accounts)). With `source.database_role:
   admin` and the admin user RDS created with the cluster (the default of `dfr configure`) there
   is nothing to run: it says
   so. `dfr setup ddl` prints the `_dfr_meta` DDL, for a DBA who applies it instead of init.

4. The systemd unit (`install.sh` copies `deploy/dsql-fallback-replicator.service` to
   `/etc/systemd/system/` and runs `systemctl daemon-reload`). It runs as `dfr` with the paths
   above; change `User` and `ExecStart` only if you installed elsewhere. It is sandboxed (read-only
   system, private /tmp and /dev, no capabilities, IPv4/IPv6/Unix sockets only, the
   `@system-service` system calls); loosen an option only if your host needs it. `install.sh`
   replaces the unit file at every upgrade, so change a setting with a drop-in, which survives
   it: `sudo systemctl edit dsql-fallback-replicator` (it applies from the next start: `dfr stop`,
   then `dfr start`). Keep `Restart=` and `RestartPreventExitStatus=` as they are: the
   [exit codes](#exit-codes) and the [sentinel](#i-restart-stop-after-repeated-crashes-sentinel) rely on them. It reads
   `/etc/dsql-fallback-replicator/env` when that file exists (`EnvironmentFile=-...`; systemd reads
   it as root before the sandbox applies). Do not enable it yet: `dfr start` does, on the cut over
   day ([b](#b-start-order-around-the-cut-over), step 6).

5. Notices: for `run`'s own notifications set `observability.sns_topic_arn`
   (`dfr config set "observability.sns_topic_arn=<sns-topic-arn>"`; empty in the example), then
   run the preparation again in the admin shell (`cd ~/dfr-setup && ./dfr-run prepare`): the
   host's policy lets it publish only to the topic the preparation saw, and the change's screen
   says so in its `then:` line (also after a change of `source.kinesis_stream_arn`, `source.cluster_id`
   or `observability.cloudwatch_namespace`, which the policy names too). The notices cover verdict
   changes, rows that differ from DSQL and tables or columns not replicated (also while the
   verdict stays DEGRADED), a failed CDC stream and `run` stopping. The subject names the CDC
   stream ("dfr examplestreamid00123456789: replication BROKEN") and the first line the host, the
   DSQL cluster and the target, so several fallbacks can share a topic; each reason comes with
   what to do, as `status` prints it. They come from `run` itself: nothing tells you when `run`
   or the host stops ([known limitations](#known-limitations)). Without a topic, init and status
   show one `·` line that says so. `run` also publishes CloudWatch metrics every minute, for your
   own dashboards or monitoring (namespace `observability.cloudwatch_namespace`, by default
   `DsqlFallbackReplicator`; nothing to set up): `Alive`, `VerdictLevel`, `CanaryLagSeconds`,
   `EndToEndLagSeconds`, `MillisBehindLatest`, `RetentionHeadroomHours`, `CanaryStalled`,
   `DlqPending`, `HoldCount`, `HoldOldestAgeSeconds`, `IncompleteTransactions`,
   `UnmappedNewTables`, `ColumnsNotReplicated`, `InfeasibleTables`, `StreamImpaired`,
   `VerifyMismatchTables`, `VerifyProcessUp`, `CommitSecondsMax` and the record counts.

### (b) Start order around the cut over

The replicator writes to a **copy-on-write clone** of the original cluster, not to the original:
the original stays exactly as it was at the cut over (a second way back: keep it until the
fallback is decommissioned), and the forward CDC of the migration (Aurora to DSQL) never reads
what the replicator writes. The CDC stream only captures changes committed after it became
ACTIVE. With `target.existing` the replicator writes to that database instead, and step 4 is
left out ([using an existing database](#using-an-existing-database)).

1. Before the cut over, create the CDC stream and wait for `ACTIVE`: the preparation script does
   both ([a](#a-infrastructure), step 3). It may be created early, while the forward CDC still
   runs: the changes it applies to DSQL then flow through the stream too, which allows a
   rehearsal ([rehearsal](#rehearsal-before-the-cut-over)).
2. Stop the application's writes to the original cluster.
3. Wait until the forward CDC has applied everything to DSQL, then stop it.
4. Create the clone, in the admin shell (getting started, Create the clone). `./dfr-run` gets the
   script from the host, shows its values and what it creates (the clone and its instance, which
   cost from now on, its own secret if a configured one is RDS-managed, the host's target policy
   for a secret or IAM, a security group only when the host cannot reach the clone, the pinned
   `cutover_at` and the host's `config.d/50-clone.yaml`), and asks:

   ```bash
   cd ~/dfr-setup && ./dfr-run clone
   ```

   Any clone taken after step 3 holds the same data, so its exact time does not matter, and the
   application may move on while the clone is being created. The script first checks that the
   host is `Online` in Session Manager, and pins `baseline.cutover_at`: its first run writes the
   time it started to `dfr-clone.<clone>.cutover_at` next to the script, before it creates
   anything and before the application writes to DSQL, and every run again uses that file, so a
   run after a timeout or expired credentials keeps it. An earlier time is safe (a little more is
   read again), and `run` reads a little earlier itself: a shard with no checkpoint starts 5
   minutes before `cutover_at` (`reads from    5m before cutover_at …`). `cutover_at` comes from
   the admin shell's clock, and a clock up to 5 minutes fast still passes SigV4, so without the
   margin `run` would skip the application's first writes. The records read again before the cut
   over are the tail the clone already holds, written again with the same values under LWW. The
   stored `cutover_at` stays as it is, and a position given with `admin checkpoint reset --to` is
   used exactly as given. With no file but an existing clone it takes 15 minutes before the
   clone's creation (on RDS the restore time, if that is earlier), and it refuses a pin older
   than three quarters of the stream's retention unless `CUTOVER_AT` is given. To set and pin
   another time, give it on the run line (put your time in place of the example):

   ```bash
   cd ~/dfr-setup && CUTOVER_AT=2026-12-03T04:59:00Z ./dfr-run clone
   ```

   Then, one line per step:
   - it creates the clone, a copy-on-write clone of `target.clone_of`, and its writer instance
     `<clone>-1` with the original writer's instance class and settings (on MySQL with the
     parameter group of [a](#a-infrastructure), step 3), tags them as the fallback of the
     original (not with the original's tags), and turns on deletion protection. On RDS
     (`target.platform: rds`) there is no clone: it restores the original instance to a point in
     time after step 3 instead (`RESTORE_TIME` at the script's top: UTC by AWS's clock, such as
     2026-12-03T04:59:00Z, after the forward CDC's last apply). The script checks it before any
     AWS call: `RESTORE_TIME: '…' is not a UTC time such as 2026-12-03T04:59:00Z`, or `… is in
     the future: RDS restores only to a time that has passed`, and nothing is created; its
     `next: fix RESTORE_TIME on the run line, then run it again` keeps the value given on the
     run line (`cd ~/dfr-setup && RESTORE_TIME='…' ./dfr-run clone`), to correct there. Right
     before the restore it reads the original instance's `LatestRestorableTime` (a few minutes
     behind AWS's clock) and stops on a later `RESTORE_TIME`, restoring nothing: `RESTORE_TIME …
     is after …, the latest time RDS can restore <instance> to`, `next: wait a few minutes and run
     it again, or give an earlier RESTORE_TIME on the run line`, with the same run line. A run
     again once the instance is restored does not check it, and a value it cannot read (`None`)
     leaves the restore to RDS's own answer;
   - it has RDS manage the clone's own admin user password and puts that secret in place of the
     original's (a secret of the configuration that is the original's admin user secret, or an
     RDS-managed one of an earlier clone; a dedicated account's secret stays,
     [database accounts](#database-accounts)), waiting until it is active;
   - for a secret or IAM, it writes the host's target policy `dsql-fallback-replicator-target-<h8>`:
     the target's secrets, and `rds-db:connect` on the clone with IAM database authentication
     ([IAM](#iam-least-privilege)). With the CloudFormation form too: the template has no target
     statement;
   - it asks the host, through Session Manager, whether it reaches the clone's database port.
     Only when the host answers no, it gives the clone a security group of its own
     (`dfr-fallback-db-<clone>`), which lets in the host's own security groups on that port only:
     a group the host shares with other network interfaces (an instance, a Lambda function; an
     interface VPC endpoint does not count) is left out, and when every group is shared it stops
     and asks for a group of the host's own (`HOST_GROUPS=<security-group-id>` on the run line).
     With no answer it changes no security group;
   - it writes the host's configuration through Session Manager, as
     `config set --by setup-clone`: `target.host` (the clone's endpoint), the clone's secret (if it
     made one), and `baseline.start: at-timestamp` with `baseline.cutover_at`, all in
     `config.d/50-clone.yaml` ([configuration files](#configuration-files-configd)). A value a
     later layer replaces is refused, with the command that takes it out. The Session Manager
     command gives `--yes` (the operator typed `yes` to `./dfr-run`); a host outside Session
     Manager gets the `config set` command to run itself, which shows the change and asks.

   Every wait fails when it runs out (`<what> is still <state> after <time>: nothing failed`,
   then `next: run it again to go on waiting`). Its last line is `clone ready: <clone>` only
   when every step is done, after `next: [host] start replication (getting started, Start
   replication):` and `dfr start`; the step before them names what was written to the host.
   Otherwise it lists what is left to you (`clone created; 1 item needs you:`, each item with its
   note and commands) and exits non-zero.
5. Cut the application over to DSQL.
6. Start replication on the clone, on the host. `dfr start` does the whole start behind one
   question: it prepares the target when it is not prepared (the first init: it checks everything
   at once, creates `_dfr_meta`, caches the DSQL catalog, derives the mapping and compares row
   counts between DSQL and Aurora), checks as `run` would, samples the conversion on the real
   records for 30 seconds before the first start, then `systemctl enable --now`. Before anything is
   written it shows what init would change (the DSQL canary table, `_dfr_meta`, the records, and
   on MySQL the triggers it saves and drops, by name), where `run` reads from, and asks whether the
   migration has finished:

   ```bash
   dfr start
   ```

   On a preparation day the answer to the migration question is no: nothing is written. `dfr
   check` shows the same checks without writing or asking anything (`✗ prepared` with init's
   would-change list while the target is not prepared), and `dfr init` prepares the target alone,
   after the same preview and question, when you want it done before the start. What is applied
   is what was shown: when the list changes between the question and the write (a trigger created
   meanwhile), init writes nothing, and `dfr start` shows the new list and exits 2. A check phase
   that fails writes nothing and asks nothing; an apply that stops part way lists what it wrote
   before it stopped. `run` refuses to start (exit code 2, `init has not passed on this target`)
   until an init finishes without a failed item; when a start fails before `run` started, fix the
   item and run `dfr start` again. The first init that passes records the target's identity (the
   clone's instances, [why run does not start](#why-run-does-not-start)): when `target.host` came
   from `config.d/50-clone.yaml`, its writer must be an instance of the clone `dfr setup clone`
   made. Once replication has started, a later init that fails (for example while DSQL is down)
   does not stop `run`; when only DSQL or AWS items fail it exits 3.

   The application already writes to DSQL (step 5), so the tables it writes to differ by those
   writes, and init fails them with a signed difference (`(+412)`: DSQL has 412 rows more) and
   the `cutover_at` that `run` reads them from. Counts do not show updated rows, so a match is
   not proof either. When every difference is a few rows more in DSQL, init says so and its
   action is the start with the option that accepts them (one more question):

   ```bash
   dfr start --accept-row-count-mismatch
   ```

   The first round of verification checks every table row by row, and `rollback` refuses a table
   until it has matched. The [trust report](#k-rolling-back-to-aurora) lists the accepted tables as
   "baseline not verified" and how many verification has matched since. Do not reload them first: by the next start the
   application has written more, and nothing replicates meanwhile. A difference the writes cannot
   explain (the target has more rows, or far fewer) points at the clone, for example one taken
   before step 3 finished: make it again; or accept it too and reload those tables with
   `dfr admin resync --tables <table>` once `run` is going. If the application can wait for the
   clone and for an init that passes (init counts every table, which takes a while on large ones),
   a `dfr init` before step 5, while nothing writes, compares exact counts. Until `run` starts
   every init compares again, so one after step 5 sees the writes. If the target cannot be trusted
   at all, set `baseline.mode: snapshot` and load the tables once `run` is going
   ([reloading tables](#reloading-tables-admin-resync)): in snapshot mode the first start's
   `next:` is `dfr admin resync --all`, then `dfr status --wait`. With `baseline.cutover_at` set
   (step 4), init warns if the CDC stream was created after it (changes in between were never
   captured), and `baseline.start: at-timestamp` starts reading there (5 minutes before it, step
   4) instead of at the trim horizon. A declared baseline needs both: from the trim horizon `run`
   would apply every record from before the cut over over the clone again, so init fails `start`.
   Init, `dfr check` and `config set` also warn about a `cutover_at` that is likely wrong:
   later than this host's clock plus 5 minutes (`cutover_ahead`), or, for a declared baseline,
   before the Kinesis stream was created (`cutover_before_stream`, in place of the CDC stream's
   warning); `init --strict` fails them ([why run does not start](#why-run-does-not-start)).
   Until replication starts, `dfr check`, `dfr init` and a `dfr start` on a prepared target say by
   when `run` must start: from where it reads, 5 minutes before `cutover_at`, plus the Kinesis
   retention, less a minute for the clocks (`cutover_at` 04:59 UTC and 24 hours give
   `start it before` 04:53 UTC the next day).
   Past it, `run` refuses to start (records may have expired) and init fails with the way to
   rebuild the target from DSQL.

   Tables that cannot be replicated fail the `mapping` item. `dfr start
   --exclude-unsupported-tables` leaves them out instead: init records them in `_dfr_meta` (as it
   records accepted row count differences), and `run`, `rollback`, `dfr status --tables`, `dfr
   status --verbose` and `verify` treat them as excluded at init; a rollback loses their changes.
   A later init keeps the record without the option: a recorded table that still cannot be
   replicated stays out, one that can leaves the record (init says so, and after replication has
   started prints the start and the resync it needs). Pass the option again to add tables that
   newly cannot be replicated. `dfr admin state reset` clears the record. A target column that is
   GENERATED is computed by the target: it is never written, and init names it only with
   `--verbose`. `dfr start` takes init's other options too (`--confirm-migration-complete`,
   `--accept-inactive-slots`, `--accept-rds-superuser`) and passes them on.

   The 30-second sample (`run --dry-run`, which writes nothing) must convert every record: when
   it finds records that do not convert it names the error code and the table, and asks `force`
   instead of `yes` (`--force` in a script): run would set those records aside as dead letters.
   Fix the mapping or the policy (`policy.fractional_seconds`, `policy.lossy`,
   `policy.zero_date`) and start again. A longer look at the conversion, without writing anything,
   is `dfr run --dry-run --duration 2m` (`--duration` and `--max-records` need `--dry-run`). Its
   items: `conversion_failed` (records that do not convert: the mapping or the policy),
   `unparseable` (records that are no CDC record `run` can read: dead letters,
   [h](#h-dead-letters)), `unmapped_tables` (records of tables the DSQL catalog cache does not
   know: [c](#c-adding-and-excluding-tables)) and `no_records` (nothing was read: write a test row
   in DSQL and run it again).
7. Wait for READY (it ends there by itself; `dfr status --watch` shows every change until Ctrl-C):

   ```bash
   dfr status --wait
   ```

   Right after the start, before `run` has judged replication, `status` says `DEGRADED  run
   started 20s ago and has not judged replication yet`.

   The first round of continuous verification is the row-level proof of the baseline (init
   compares row counts only): `rollback` refuses tables that never matched. A round compares every
   table row by row, so a large database needs hours for its first round
   ([verification](#verification)). READY comes within minutes, as `READY replication is current;
   N of M tables not verified yet`: until that becomes `replication is current (lag …): safe to
   roll back`, `rollback --apply` does not pass yet (its `verified` check refuses those tables).
8. Within the first weeks, run the rollback dry run ([l](#l-rollback-dry-run)).

With `target.existing`, steps 2 and 3 are still required: the forward CDC must be stopped before
this replicator writes, otherwise each direction undoes the other's changes and the replicator
cannot detect it.

#### Rehearsal before the cut over

The whole path can be exercised on real data before the cut over, while the forward CDC still
runs: the forward CDC's writes into DSQL flow through the CDC stream like the application's will.

1. Create the CDC stream and the Kinesis stream (b, step 1) and wait for `ACTIVE`.
2. Write a separate configuration, `rehearsal.yaml`, next to the service's, from its
   `config.yaml` (after `dfr configure`, while the service does not run):

   ```bash
   dfr configure --rehearsal rehearsal
   ```

   It shows the file and asks `yes` (without a terminal it only shows it, exit 2). The file has
   the same source and the target `<clone_of>-rehearsal` in the production target's place (the
   rehearsal clone, under another cluster name than the production clone's), so its `_dfr_meta`
   lives in that clone and goes away with it. It has the production `source.cdc_stream_id`, so
   what it reports looks like production: its `observability.sns_topic_arn` is empty and its
   `observability.cloudwatch_namespace` is `<the service's>/rehearsal`, so that its metrics do not
   mix with production's. The rest is `config.yaml`'s own (never `config.d/`'s), the target's
   credentials too, but a `password_env` is a variable of its own: the service's name with
   `_REHEARSAL` after it (`DFR_TARGET_PASSWORD_REHEARSAL`), so that nothing done for the
   rehearsal writes the password the service logs in with; the done screen gives `dfr --config
   rehearsal config set-password …` for each (asked twice, not shown). There is no
   `baseline.cutover_at`: the rehearsal clone's script writes its own, with its secret if it made
   one, into `rehearsal.d/50-clone.yaml` (step 3), never production's `config.d/`. The clone's
   name must be new in the account and Region: the rehearsal clone's script stops at a cluster or instance of
   that name that is not tagged as the original's fallback (`dfr:fallback-of`), changing nothing
   of it. It is written `root:dfr 0640`, with `rehearsal.d/` (0750); it never writes over a
   file (`rehearsal.yaml is there already`) or an earlier `rehearsal.d/`, and it refuses while
   the service or a background resync runs. A name is letters, digits, `_` and `-` (`_` is no
   RDS name: refused for the clone), 64 at most, never `config`.

   Every command for it is the wrapper's `dfr --config rehearsal` before the command (the name
   first, before any other word): the file `/etc/dsql-fallback-replicator/rehearsal.yaml` (a file of its own, never
   a link) in place of the service's, nothing kept between commands. Its screens print their
   commands so (`next: … dfr --config rehearsal run`), so a command copied from them runs with
   the rehearsal's file. With `password_env`, its passwords come from the service's environment
   file, as the service's do: `dfr --config rehearsal config set-password <NAME>` writes its own
   variable there; one the service's configuration reads too is refused before anything is asked
   (`… is the service's password variable too`), with the commands that give the file a variable
   of its own. `dfr start`, `dfr stop` and the systemd unit are the
   service's only: with `--config` they run as the service user and refuse, with the
   rehearsal's foreground run (step 5); `dfr --config rehearsal` alone says what to do next for
   its file.
3. Clone the original cluster **after** the stream is ACTIVE, with the rehearsal's own scripts.
   On the host, in a terminal, `dfr --config rehearsal setup` prints the admin shell's commands that get
   the rehearsal's preparation script (they name `rehearsal.yaml`); run them there (`./dfr-run
   prepare-rehearsal --local` last, which shows and asks). That script
   finds the streams and the roles there already, and writes `~/dfr-setup/dfr-fetch-rehearsal`
   next to `dfr-fetch`. For a new admin shell (another PC or person, or CloudShell in another
   Region), `dfr --config rehearsal setup tools` on the host prints the block that writes its
   tools, what the rehearsal's `More: on this host, dfr --config rehearsal setup tools` line
   names. Then, in the admin shell:

   ```bash
   cd ~/dfr-setup && ./dfr-run clone-rehearsal
   ```

   That script writes `rehearsal.d/50-clone.yaml`, for the file it was printed from, and never
   the service's `config.d/`, and it ends with `dfr --config rehearsal` (what to do next for it),
   never `dfr start`; its pin is `dfr-clone.<rehearsal clone>.cutover_at`, so the
   production clone's first run pins a time of its own. For a secret or IAM it writes the host's
   target policy (the rehearsal clone's secret, or `rds-db:connect`); the production clone's
   script writes it again on the cut over day. Changes committed before the clone are in it;
   later ones arrive through the stream, so the rehearsal clone converges to DSQL. A clone taken
   before ACTIVE would miss what was committed in between.
4. `dfr --config rehearsal init --confirm-migration-complete`: it shows what it would change and asks
   `yes` (the forward CDC does not read the rehearsal clone, which is what the flag declares).
   While the forward CDC lags, row counts can differ: wait, or accept with
   `--accept-row-count-mismatch`.
5. `dfr --config rehearsal run --dry-run --duration 2m`, then `dfr --config rehearsal run` in a
   terminal (not the
   systemd unit): it shows its start judgement, where it reads from and the target it writes to,
   and asks `Type yes to start replication in the foreground` (Ctrl-C stops it). Then, in another
   terminal, `dfr --config rehearsal status --watch` until READY.
6. `dfr --config rehearsal verify` for every table (it asks `verify`), and `dfr --config rehearsal
   rollback --dry-run`: the mapping, the conversions, the throughput and the rollback plan are now checked
   on real data.
7. Take the rehearsal down in its own two parts, as [m](#m-taking-the-fallback-down) takes the
   service's. Stop its foreground run first (Ctrl-C in its terminal). Then its host part, as
   root: `dfr --config rehearsal teardown` refuses, since the host part runs as root and with
   `--config` the wrapper runs it as the service user, so it is the program itself:

   ```bash
   sudo DFR_STATE_DIR=/var/lib/dsql-fallback-replicator \
     DFR_ENV_FILE=/etc/dsql-fallback-replicator/env \
     /opt/dsql-fallback-replicator/bin/dsql-fallback-replicator \
     /etc/dsql-fallback-replicator/rehearsal.yaml teardown
   ```

   It shows what it does and asks as `dfr teardown` does, `delete` for the rehearsal clone
   included (a final snapshot is kept). It never touches the service's unit: the preview's first
   row is `! service  not touched: its unit runs only /etc/dsql-fallback-replicator/config.yaml`,
   and the steps say so too. It saves the final status and trust report in
   `/var/lib/dsql-fallback-replicator`, drops the rehearsal's `_dfr_meta` and the DSQL canary, and
   ends with the rehearsal's AWS part:

   ```
   host part done: _dfr_meta and the DSQL canary are dropped;
   the final reports are in /var/lib/dsql-fallback-replicator

   next: [admin shell] take the AWS part down; it shows what it deletes, then
   asks (getting started, Taking the fallback down):
       cd ~/dfr-setup && ./dfr-run teardown-rehearsal

   More: on this host, setup tools of
         /etc/dsql-fallback-replicator/rehearsal.yaml (the block that writes
         ~/dfr-setup on a new admin shell: another PC or person, or CloudShell
         in another Region)
   ```

   The service's `config.yaml` reads the same Kinesis stream here, so in the admin shell that
   AWS part deletes only the rehearsal clone, when `delete` was typed and it carries the tag
   `dfr:fallback-of=<original>` (its deletion protection off first, a final snapshot kept),
   and its security group `dfr-fallback-db-<rehearsal clone>`, once no database uses it. Under
   `kept:` it lists the CDC and Kinesis streams, the CDC role, the host's policies and, for
   MySQL, the parameter group: the service's `config.yaml` uses them too. Last, delete
   `rehearsal.yaml` and `rehearsal.d/`; until then `dfr --config rehearsal` alone gives the step
   that is left (`the host part was taken down at … (this file's own teardown)`, with
   `./dfr-run teardown-rehearsal`, then that deletion). A host part that stopped
   short is finished with the same `sudo` command, never `dfr teardown`, which is the service's.
   Writing `rehearsal.yaml` again after its host part starts a new rehearsal.

   To delete the rehearsal clone by hand instead, turn its deletion protection off first
   (`modify-db-instance --db-instance-identifier` for an RDS instance), then delete it and its
   security group:

   ```bash
   aws rds modify-db-cluster --db-cluster-identifier <rehearsal-clone> \
     --no-deletion-protection --apply-immediately --region <region>
   ```

   The production clone starts with its own `_dfr_meta`, and its script sets
   `baseline.start: at-timestamp` with its own `baseline.cutover_at`, so it does not re-read the
   rehearsal period (init refuses a declared baseline read from the trim horizon).

Two replicators reading one Kinesis stream share its read limits per shard (five `GetRecords`
calls per second), so stop the rehearsal before production replication starts.

### (c) Adding and excluding tables

`status` shows `unmapped_new` when DSQL has a table that the target does not: a rollback would
lose its data. With `observability.sns_topic_arn`, `run` notifies it (and `columns_not_replicated`
below), though the verdict is only DEGRADED, and the `UnmappedNewTables` and
`ColumnsNotReplicated` metrics count them.

1. Create the table on the target with matching columns and primary key
   (`dfr shell target --write`).
2. `dfr admin mapping refresh` re-reads both catalogs, shows the change (`unmapped-new → ok`)
   and asks `yes` before it caches them, then prints the resync of the newly mapped tables. A
   running `run` takes the request within a minute, and picks a new mapping up by itself within 10
   minutes anyway.
3. Copy its current rows ([reloading tables](#reloading-tables-admin-resync)):
   `dfr admin resync --tables schema.table` (it shows what it replaces and asks). It first waits
   until `run` replicates the table with the same mapping. The resync runs next to `run`:
   last-writer-wins keeps any newer change.
4. `dfr verify --tables schema.table`.

To leave a table out on purpose, add it to `mapping.exclude_tables` (or keep only whole schemas
with `mapping.include_schemas`), then apply the change with `dfr start` (the configuration is read
at start): on a running `run` it lets init check the change, shows what init would change, asks
once, then restarts `run`. `config set` prints it. Each asks, so run them one at a time:

```bash
dfr config set mapping.exclude_tables+=app.audit
```

then:

```bash
dfr start
```

Entries are exact `schema.table` names: a pattern such as `app_demo.*`, or a misspelt name, is
accepted but matches no table, so nothing is excluded; check the `N excluded` count of init's
mapping line. `dfr config set mapping.exclude_tables-=app.audit` takes it back; what changed in it
while it was left out was not replicated, so after the `dfr start` that applies it,
`dfr admin resync --tables app.audit` copies it (the same for a schema added to
`mapping.include_schemas`). The replicator sees only the DSQL tables its database role can read
(the catalog is read from `information_schema`), so granting `SELECT` per schema
([database accounts](#database-accounts)) is the other way to choose what is replicated.

`columns_not_replicated` means a replicated DSQL table has a column the target does not have,
usually added by an application release after the cut over. Its values are not copied, so a
rollback would lose them; `rollback` refuses until this is resolved. Apply every DSQL schema change
to the target first, then:

1. Add the column to the target table (same name, a type the replicator can convert), with
   `dfr shell target --write`.
2. `dfr admin mapping refresh`. A running `run` takes the new mapping within a minute.
3. `dfr admin resync --tables schema.table` fills the values written before step 2.

To leave a column out on purpose, list it in `mapping.exclude_columns` (its keys are tables:
`dfr config set mapping.exclude_columns.app.orders+=note`), then `dfr start`. A
target column that is GENERATED needs nothing: the target computes it, and the DSQL column of its
name is not reported.

`infeasible` (BROKEN) means a table cannot be replicated as it is (for example a key type the
target cannot hold, or a target primary key column DSQL does not have). `dfr status --tables
schema.table` gives the reason. Fix the target table, or exclude it. Tables excluded with
`--exclude-unsupported-tables` are listed as `excluded at init` (`dfr status --tables --verbose`,
`dfr status --verbose`); after fixing one, `dfr start` lets init take it off that record and
restarts `run`, then `dfr admin resync --tables schema.table`.

`table_warnings` lists tables that replicate with a caveat (a shorter target column, a lossy
conversion). `dfr status --tables` shows the tables that need a look, each with its command, and
`dfr status --tables --verbose` every table and how it maps. `status` lists them as a note during
the first 30 days after the first run, without lowering the verdict; `status --tables --verbose`
always shows them.

To pin the derived mapping, `dfr admin mapping export` prints a `mapping:` section that names
every table explicitly. Put it in a drop-in of your own (`config.d/40-mapping.yaml`,
[configuration files](#configuration-files-configd)) or replace the configuration's `mapping:`
section with it (do not add it below: a key given twice is refused, with both line numbers), then
edit what should differ. It has every `mapping` setting: `include_schemas` and `exclude_columns`
as configured, and `exclude_tables` with the tables excluded by name or at init (not those
`include_schemas` leaves out), so the same tables and columns stay excluded.

### Configuration files (config.d)

The configuration `run` reads is the main file and the drop-ins in the directory next to it,
`<stem>.d`: `config.yaml` reads `config.d/*.yaml`, a rehearsal's `rehearsal.yaml` reads
`rehearsal.d/*.yaml`. They merge in this order, a later one winning:

1. `config.yaml`, the file you wrote and installed. The tool never rewrites it.
2. `config.d/*.yaml`, in name order:
   - names below `50` are yours (`10-policy.yaml`, `40-mapping.yaml`): drop-ins you write and
     install yourself, root:dfr 0640 like the main file;
   - `50-clone.yaml` is written by `dfr setup clone`'s script (`config set --by setup-clone`):
     `target.host`, the clone's secret (if it made one), `baseline.start` and `baseline.cutover_at`.
     Each run of the clone script replaces it whole;
   - `90-local.yaml` is written by `config set` (and by `dfr configure` once a configuration
     is installed);
   - any other name from `50` up is refused when the configuration is read, with the command that
     renames it, so the tool's values always win over your drop-ins.

   A new `config.yaml` over a `config.d` an earlier configuration left (another cut over on the
   same host, [m](#m-taking-the-fallback-down)) would take that one's values: `dfr configure`
   refuses before its first question (exit 2, nothing asked or written) while a drop-in the tool
   wrote (`50-clone.yaml`, `90-local.yaml`) sets a value there, names each file, who wrote it,
   when and the keys it sets, and prints the move of those files aside, then `dfr configure`. If
   `config.yaml` was moved or deleted by mistake on a host whose fallback still runs, put it back
   instead (the refusal's other `next:`): its `config.d` goes with it.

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

   Your own drop-ins (below `50`) stay where they are and keep applying: the preview lists them
   under `config.d stays and applies over it:` before the question.
3. `DFR__SECTION__KEY` variables (in the environment file, or the environment). Through `dfr`,
   only the environment file's: sudo drops the caller's `DFR__…` variables (and `DFR_CONFIG`), so
   one set in your shell applies only to the program run directly.
4. `--set KEY=VALUE` on the command line, for one command that reads only (`dfr check`, `run`,
   `rollback --dry-run`; a command that changes something refuses it, and one that acts with
   the service's configuration names `config set` with the values given).

Mappings merge key by key; a list or a scalar of a later layer replaces the earlier one whole
(`KEY+=ITEM` writes the whole resulting list into `90-local.yaml`). Only `*.yaml` names not
starting with `.` are read, so the `.bak` copies are not; a symlink is refused. Every file and
the directory must belong to root (or to the user running the command) and not be writable by
group or others, and the service user must be able to read them: what they say is what the
service does.

Change a value with `config set`: it shows the change, asks `yes`, writes it, and prints
the command that undoes it and what to run next (`dfr start`, which checks the change and
restarts `run` after asking; before the first start `dfr check`):

```
$ dfr config set baseline.mode=snapshot mapping.exclude_tables+=app.audit
would change config.d/90-local.yaml:
  baseline.mode           declared (config.yaml:10) → snapshot
  mapping.exclude_tables  [] (default) → [app.audit]

Type yes to write it: yes
changed in config.d/90-local.yaml (the previous one: 90-local.yaml.bak):
  baseline.mode           declared (config.yaml:10) → snapshot
  mapping.exclude_tables  [] (default) → [app.audit]
to undo:
    dfr config set mapping.exclude_tables-=app.audit baseline.mode=

next: apply it: this checks the change, then restarts replication with it
(it shows what it changes, then asks):
    dfr start
```

- `config set` takes several assignments at once:
  - `KEY=VALUE` sets a value; `KEY=null` writes an explicit null for an optional key (no SNS
    topic over the one `config.yaml` sets, for example);
  - `KEY+=ITEM` and `KEY-=ITEM` add or remove an item of a list (or of a map of lists, such as
    `mapping.exclude_columns.app.orders+=note`); `KEY=VALUE` on a list is refused with the `+=`
    form;
  - `KEY=` takes the key out of `90-local.yaml`, so the value below it applies again. A key
    `90-local.yaml` does not set has nothing to take out: it exits 2 and names `KEY=null` when
    the key takes a null;
  - a name of your own that ends in `+` or `-` (a column override, say) cannot be told from the
    operator: put that one in `config.yaml` or a drop-in of yours.
- Nothing to change (the values already in effect): no question, exit 0. Without a terminal it
  needs `--yes`, else it previews and exits 2.
- After writing, the tool reads the configuration again and checks that every value it wrote is
  in effect. When a later layer (a `DFR__` variable) replaces one, it puts the previous file
  back, exits 1 and names the layer that wins. The previous file stays as `<name>.bak`.
- `dfr config` checks the configuration as `run` reads it and says what needs a look (a value a
  later file replaces, with the command that takes it out); `dfr config --verbose` shows every
  effective value and the file and line that set it, `dfr config target.host` those keys,
  `--changed` only what differs from the defaults, `--json` both documents in one. `dfr config
  --file FILE` checks a candidate file with the installed drop-ins over it, before you install it.
  A word with `=` is refused with the `config set` command it meant.
- `config set` and `config set-password` run as root through the wrapper (they write
  root's files under `/etc`); `dfr config` runs as the service user and changes nothing.

`baseline.cutover_at` takes a date, a time and a timezone: dfr's own form, as its screens show a
time (`2026-12-03 04:59 UTC`, the seconds optional), or ISO 8601 with `Z` or an offset
(`2026-12-03T04:59:00Z`, `2026-12-03T13:59:00+09:00`). Quote dfr's form for the shell, since it
has spaces: `dfr config set baseline.cutover_at='2026-12-03 04:59 UTC'`, which writes it to
`90-local.yaml` as `2026-12-03T04:59:00Z`. Anything else is refused (exit 2), in `config set`, in
a YAML file and in a `DFR__` variable alike: a number or an epoch (`20261209` would have been
1970-08-23 12:06 UTC, and `run` would have read every record since the stream was created), a
date alone, a time with no date, a time with no timezone (`2026-12-03T04:59:00 has no timezone`,
with `add one, e.g. 2026-12-03 04:59 UTC`), a day or an hour that does not exist
(`2026-02-30 04:59 UTC is not a real date and time`, in either form), a word (`now`, `today`,
`yesterday`) and empty text (in `config set`, `KEY=` takes the key out instead). `config set`
says it before anything is planned or written:

```
$ dfr config set baseline.cutover_at=20261209
error: baseline.cutover_at: 20261209 is a number, not a time
  why: a number counts seconds since 1970: 20261209 would be
       1970-08-23 12:06 UTC

  next: give a date and a time, e.g. 2026-12-03 04:59 UTC:
    dfr config set baseline.cutover_at='<cut over time>'
```

A time it takes but that is likely wrong is a warning of the preview and of the written screen
(`! baseline  cutover_at … is later than this host's clock …`, the codes of
[why run does not start](#why-run-does-not-start)); `dfr check` and init say it too.

`run` reads the configuration when it starts. `status` says when the files differ from what the
running `run` loaded (`config_not_applied`, a note), and `dfr check` when they differ from what
init checked (`config_not_checked`: before the first start it blocks, after it `dfr start` lets
init check the change and restarts `run`, behind one question). `dfr` alone says it too:
`replication is running (…); the configuration changed since it started (config.d/90-local.yaml)`,
with `dfr start`. `dfr configure` on a host with an installed
configuration never rewrites `config.yaml`: it asks with the effective values as defaults, shows
the keys `50-clone.yaml` sets instead of asking them, and writes the answers that differ into
`90-local.yaml` after showing them and `yes`. To write a fresh `config.yaml` with it, move the
installed one away first.

Each value item of `dfr config` ends with its code (`config set-password` has one of its own);
the item for a file that does not load at all (not valid YAML, cannot be read) has none:

| Code | Mark | When | What to do |
|---|---|---|---|
| `config_invalid` | ✗ (exit 2) | a value the configuration refuses, with the file and line that set it (`set by` a variable or `--set`; `includes` when the file and those overrides are checked together); `run` would not start with it | change it where the item says: `sudoedit` the file it names; a value in a tool's drop-in (`50-clone.yaml`, `90-local.yaml`) is taken out of that file, because `dfr config set KEY=VALUE` cannot write to a configuration that does not load; a variable or `--set` is changed where it is given; `dfr configure --example` explains every setting |
| `config_warning` | ! | a value that works but needs a look, such as a key given under both its old and its new name | what the item says (for the old name: keep only the new one) |
| `config_replaced` | ! | a value of `config.yaml` a later layer replaces (a later drop-in, a `DFR__` variable, `--set`), so the one in `config.yaml` is not in effect (the clone's values from `50-clone.yaml` are a note of `--verbose`, not this item) | the command the item prints takes the later value out (`dfr config set KEY=` for `90-local.yaml`, else `sudoedit` of the drop-in or env file that sets it; a shell variable or `--set`: leave it out), so that `config.yaml`'s value applies again; keep both only on purpose |
| `password_unused` | ! | `config set-password` wrote a variable the configuration does not read (not a `password_env`) | `dfr config set target.credentials.password_env=<NAME>` to have the run account use it |

Keep copies of the configuration off the host ([replacing the host](#replacing-the-host)):
`config.yaml`, `config.d/` and the environment file, or at least `dfr config --changed --json`.

---

### Using it as a continuous replica

The replicator was built for the way back after a migration, but nothing in it needs one: it is
a one-way, continuous replication from Aurora DSQL into an Aurora (or RDS) MySQL or PostgreSQL
target, with verification and `status`. For a target that is not a clone of the data, for
example a reporting copy:

- When `target.host` is a database's own RDS endpoint (a cluster's writer endpoint or an
  instance's), say which database it is with `target.existing`
  ([using an existing database](#using-an-existing-database)): teardown then never deletes it,
  and the access script grants the host's access (`cd ~/dfr-setup && ./dfr-run access`, after the
  preparation). For such a host with neither `target.existing` nor `target.clone_of`, `dfr setup
  access` stops with the command that says so: `dfr config set target.existing=<id>`, with
  `target.platform=rds` for an instance's endpoint and `baseline.mode=snapshot` when the declared
  baseline has no `cutover_at`. The steps below then apply, the access script included, and
  without a terminal step 3 also needs `--confirm-target <id>`.
- For a CNAME or another host, leave `target.existing` out and follow the steps below as they
  are: the host's access to the target and its secret is yours to grant.

1. Create the target tables yourself: the same schema and table names (or
   `mapping.table_overrides`) and the same primary keys. `dfr status --tables --verbose` shows how
   each DSQL column maps after init. DDL is not replicated: change both sides by hand later, then
   `dfr admin mapping refresh`.
2. In the configuration set `baseline.mode: snapshot` (the target does not match DSQL yet) and
   leave `target.clone_of` out (it only feeds `dfr setup clone`). If the Kinesis stream is older
   than its retention, also set `baseline.cutover_at` to the current time: `run` refuses to start
   where records may have expired, and init says so with the time filled in. Create the Kinesis
   stream and the CDC stream with the preparation script ([a](#a-infrastructure), step 3);
   `dfr setup clone` is not for this use.
3. `dfr start --confirm-migration-complete`: it prepares the target (init), checks, samples the
   conversion and starts, behind one question. The option confirms that nothing replicates from
   the target back into DSQL (that would loop); with no migration there is nothing to stop.
4. Load the current rows while `run` applies the changes
   ([reloading tables](#reloading-tables-admin-resync)): `dfr admin resync --all` (the first
   start's `next:` names it), then `dfr verify`. Until the tables are loaded, `status` is BROKEN
   with `baseline_not_loaded`. The CDC stream must be `ACTIVE` before the load starts: changes
   from then on come through it, and last-writer-wins keeps the newer of the two.

What to know before relying on it:

- The target is the replicator's: nothing else may write the replicated tables (a write leaves no
  watermark, and a later change from DSQL overwrites it). Reading is fine.
- Readers see each row converge, not whole transactions: a transaction in flight can be partly
  applied, foreign keys are not enforced while replicating, and on MySQL the triggers of
  replicated tables are set aside (init saves and drops them).
- One replicator per CDC stream, Kinesis stream and target, as one process under systemd.
  Throughput is in `bench/README.md` (thousands of changed rows per second per host).
- The `dry_run_overdue` note appears after 30 days without a rollback dry run: a note only,
  which does not lower the verdict (`rollback.dry_run_reminder_days`). Do not run `rollback
  --apply`: it freezes replication for good and hands the target to an application.

### Using an existing database

With `target.existing` the replicator writes into a database that exists now (an Aurora cluster
or an RDS instance), with no clone: `dfr configure` asks for it (answer 2 at "Where does the
replicator write?", or `dfr configure --target-host <writer endpoint>`), and writes
`target.existing`, `target.host` and, for an instance endpoint, `target.platform: rds`.
`target.host` must be the database's own RDS endpoint (the cluster's writer endpoint, or the
instance's): a proxy, a custom endpoint, a CNAME or an address is refused, since the two keys
must name one database. For such a host leave `target.existing` out and follow
[using it as a continuous replica](#using-it-as-a-continuous-replica).

What dfr does on it, and what it never does:

- init creates `_dfr_meta` on it and, on MySQL, saves and drops the triggers of the replicated
  tables (teardown or a rollback creates them again as their definers). Each `DROP TRIGGER` waits
  at most 10 seconds for a transaction on its table (`trigger_lock_wait`): run init again when
  the table is quiet.
- It never changes the database's settings: a remedy about the binlog, `binlog_format`,
  `max_allowed_packet`, `log_bin_trust_function_creators` or an inactive PostgreSQL slot is
  addressed to the database's owner, with no command. A run account that looks like the master
  user is a warning (`dfr setup sql` prints the grants of a dedicated account).
- One dfr deployment per database: a `_dfr_meta` of another setup is refused
  (`other_setup_existing`), with no `admin state reset`; `dfr admin state reset` itself refuses
  it too (that setup's own teardown drops it), and empties nothing.

The first init (and the first `dfr start`) shows what it changes on the database and asks for
the database's identifier, as `target.existing` holds it, instead of `yes`. Any other word, or
Enter, changes nothing. Without a terminal, `--confirm-migration-complete --confirm-target <id>`
confirms both. Before the first init it also checks:

- `existing_fk_children`: tables outside the replication with foreign keys to replicated tables
  (foreign keys are not checked while replicating, so their rows are not deleted with the rows
  they reference);
- `existing_rows` (`baseline.mode: snapshot`): replicated tables that hold rows, which the first
  load (`dfr admin resync --all`) replaces with DSQL's.

Each is a failure until `--accept-target-rows` accepts it (a warning then). With a declared
baseline (`baseline.mode: declared`), `baseline.start: at-timestamp` and `baseline.cutover_at`
are the time the database last held what DSQL held.

Once the access script recorded the host's access (`config.d/50-access.yaml`), or init ran on
the database (`existing-init.json` in the state directory), `target.existing`, `target.host` and
`target.clone_of` cannot be changed until the fallback is taken down: a change would leave what
dfr added on the database. `target.port` and the credentials stay settable.

When to use it: the target is a database you keep (a reporting copy, a database the
application used before the migration and still holds, a database of another team), so it must
outlive the fallback. Without it dfr makes a clone at the cut over (`target.clone_of`) and the
teardown deletes the clone; with it there is no clone, the teardown never deletes the database,
and nothing in dfr deletes, stops, reboots, renames or modifies it: no `modify-db-*`, no
`--apply-immediately`, no parameter group (made, attached, changed or read), no tag on it, no
security group attached to it, no address range or prefix-list rule, no IAM database
authentication turned on, no master password managed or secret rotated. The binlog and the other
server settings it needs are its owner's to set.

What the access script does, per engine and platform (it decides from the host and the
describe; `target.platform` is only compared):

| | Aurora (the cluster's writer endpoint) | RDS instance (the instance's endpoint) | RDS Multi-AZ DB cluster (the cluster endpoint) |
|---|---|---|---|
| describe | `rds describe-db-clusters` | `rds describe-db-instances` | `rds describe-db-clusters` |
| engine | `aurora-mysql`, `aurora-postgresql` | `mysql`, `postgres` | `mysql`, `postgres` |
| stops if | a replica (`ReplicationSourceIdentifier`) | a read replica, or an Aurora instance (use the cluster) | a replica |
| `rds-db:connect` on | `DbClusterResourceId` (`cluster-…`) | `DbiResourceId` (`db-…`) | `DbClusterResourceId` |
| the master user's secret | refused unless `MASTER_SECRET=yes` | same | same |
| host policy | `dsql-fallback-replicator-target-<h8>` on the host's role | same | same |
| ingress | one rule, only when the host cannot reach the port and `INGRESS_GROUP=` names one of the database's groups | same | same |
| record | `config.d/50-access.yaml` on the host, written by root through Session Manager | same | same |
| teardown | revokes the recorded rule and deletes the target policy; never touches the database | same | same |

The ingress rule. When the host does not reach the database's port, the script changes none of
the database's settings and adds no rule: it writes the host's target policy and its record
(`(not reached yet)`) and ends not done, with what it needs: run it again with
`INGRESS_GROUP=<security-group-id>` (one of the database's own groups; it names the group when
exactly one of its groups serves only that database). It then adds one rule to that group: tcp
on the database's port, from the host's own security group (never an address range and never
`0.0.0.0/0`), described `dsql-fallback-replicator <h8>` and tagged on create with
`dfr:ingress-of=<h8>` and `dfr:target=<id>`. A rule of that shape there already is used as it
is: a rule dfr did not tag is never recorded, and never revoked. The rule's id, group, source and
port go into the host's record (root writes `config.d/50-access.yaml`), and the teardown revokes
that rule by id, and only when the group, the source, the port and both tags are still as
recorded; a rule that differs, a dfr-tagged rule it did not record, or a rule with only dfr's
description is shown and kept: the teardown is still done (exit 0), its verdict counts the rules
kept, and a `then:` names them for the database's owner to revoke if they are not used (no
command: they are the owner's). A group that also serves
other resources (other databases or network interfaces) needs `SHARED_GROUP=yes` as well: the
rule lets the host reach all of them on that port. The host needs a security group of its own
(one no other network interface has).

Another VPC: the script grants no rule across VPCs. Allow the host's address range or a peered
group on the database's port by hand (your network team's change), then run the access script
again: it finds the host reaching the database and adds no rule.

Customer managed KMS keys: for a secret encrypted with a customer managed key, the target policy
allows `kms:Decrypt` on that key only through Secrets Manager (`kms:ViaService`) and only for
that secret (`kms:EncryptionContext:SecretARN`). The key's own policy must allow the account's
IAM policies (the default key policy does); a key policy that names its principals needs the
host's role added by the key's owner. The script reads each key (`kms:DescribeKey`) and says
so in its look.

Triggers (MySQL): init saves each trigger of a replicated table in `_dfr_meta` and drops it,
waiting at most 10 seconds for a transaction on its table (`trigger_lock_wait`: nothing is lost,
run init again when the table is quiet). The teardown's host part and a rollback create each
again as its own definer, in its saved firing order, each waiting at most 10 seconds for its
table: never as another account. One the account may not create so (error 1227, without the
privilege to name another definer) stays saved: the
teardown writes its statement to `pending-triggers-<config>.sql` in the state directory (mode
0600), keeps `_dfr_meta`, and names the file for the database's owner, who creates each trigger
as its definer from it. Then take the host part down again (`dfr teardown`): it finds them there
and drops `_dfr_meta`. `dfr admin state drop` refuses the same until that file holds each
statement (its `--force` drops them for good, and the file is then their only copy). A trigger of
that name already on the table, not as dfr saved it, is taken as the owner's.

Rows and foreign keys: replicated tables that hold rows before the first init are a failure in
snapshot mode (`existing_rows`): the first load (`dfr admin resync --all`) replaces them with
DSQL's and deletes the rows DSQL lacks. Tables outside the replication with foreign keys to
replicated tables are a failure too (`existing_fk_children`): foreign keys are not checked while
replicating, so their rows are not deleted with the rows they reference. `--accept-target-rows`
accepts both (each a warning then).

A database that held what DSQL held at the cut over (the application wrote to it until then and
not after): the declared baseline skips the first load. Set `baseline.mode: declared`,
`baseline.start: at-timestamp` and `baseline.cutover_at` to the time it last held what DSQL held,
before the first start; the first init compares the row counts (`baseline_mismatch`). Otherwise
keep `baseline.mode: snapshot`.

With the CloudFormation form of the preparation: the template grants no access to the target
(leave its `DbResourceId` empty where an older template has one); run `./dfr-run access` after
the stack is deployed.

The admin shell's IAM actions for the access script are in [IAM least
privilege](#iam-least-privilege); a dedicated database account is in [database
accounts](#database-accounts). What the teardown leaves: [m](#m-taking-the-fallback-down).

## Recovery

### Why run does not start

`run` judges before it takes the lease whether it can start, and `dfr check` makes the same
judgement, together with init's checks, without starting or writing anything (read-only, as the
service user). `dfr start`, the end of `init` and the end of the dry run show it too. A target
init has not prepared is one item, `✗ prepared`, with what init would change; `dfr start`
prepares it after showing that list and asking.

```
$ dfr check
check: run would not start yet: the target is not prepared
  ✗ prepared  init has not run on this target [not_prepared]
              → starting replication prepares it: it shows the list below
                and asks first

init would change:
  in DSQL
    create the schema dfr and its canary table dfr._dfr_canary
  on the clone app-fallback of app
    create _dfr_meta (schema version 2)
    record the stream identity
    save and drop 3 MySQL triggers (a rollback creates them again):
      app.trg_audit, app.trg_stock, app.trg_total

next: prepare the target and start replication:
    dfr start

More: dfr check --verbose (29 checks passed)
```

Each item ends with its code. The checks run in this order, which is also `run`'s; a check that
cannot be made after an earlier one failed is skipped. Exit codes: 0 `run` would start, 1 a check
says no (not prepared included), 2 an invalid configuration, 3 cannot tell (also when only
DSQL could not be checked), 4 frozen ([exit codes](#exit-codes)). When an item blocks, the `·`
notes wait for `--verbose` and the `More:` line counts them; start's own refusals (`not started:
…`) end with the way on (`next: fix the item above, then start again`).

| Code | Mark | When | What to do |
|---|---|---|---|
| `aws_missing` | ✗ | before the clone: the host has no access to the Kinesis stream yet (no preparation was printed on this host, and the preparation grants it), cannot read it (AccessDenied after a preparation, or it does not exist), or no CDC stream delivers to it: the AWS preparation is not done | the preparation in the admin shell: the bootstrap block the item prints, or `cd ~/dfr-setup && ./dfr-run prepare` (getting started, Create the AWS resources) |
| `cdc_not_active` | ✗ | before the clone: the CDC streams that deliver to the Kinesis stream are FAILED or deleted | a new CDC stream, in the admin shell (`cd ~/dfr-setup && ./dfr-run stream`, [f](#f-cdc-stream-failed)) |
| `no_clone` | ✗ | `target.clone_of` is set and `config.d/50-clone.yaml` is not there: not made yet, nothing is opened. Also `no clone: a teardown is recorded on this host`, until both parts are done and the configuration is installed again (then `[aws_missing]`, [m](#m-taking-the-fallback-down)) | on the cut over day, create the clone once the migration's replication has stopped: the clone's script in the admin shell (`cd ~/dfr-setup && ./dfr-run clone`), then `dfr start`. After a teardown, or when AWS does not answer (`see the next step`): `dfr` |
| `no_access` | ✗ | `target.existing` is set and the access script has not recorded the host's access to the database (`config.d/50-access.yaml` is not there): `not yet: the host's access to the target is not done`, nothing is opened | the access script in the admin shell (`cd ~/dfr-setup && ./dfr-run access`, [using an existing database](#using-an-existing-database)), then `dfr start`. After a teardown: `dfr` |
| `not_prepared` | ✗ | init has not prepared this target: `_dfr_meta` missing, no init passed, the stream identity unrecorded, or the configuration changed before the first start (`--verbose` names which) | `dfr start`: it prepares the target after showing what init changes, and asks; `dfr init` prepares it alone |
| `migration_not_confirmed` | ✗ (`dfr init`, `dfr check`) | the migration was not confirmed finished | finish it first ([b](#b-start-order-around-the-cut-over)), then `dfr start`: it asks |
| `target_unrecorded` | · | the first init has not passed yet, so the target's cluster is not recorded | nothing: the first init that passes records it |
| `target_unreachable` | ✗, cannot tell (3) | the target does not answer as the run account (the item names the cause: timed out, refused, unknown host) | before the first start: check that this host reaches the target's port (security groups, DNS, the writer endpoint; the clone's script checks it), then `dfr check`. After it: `dfr status`; `run` retries the target without a limit ([e](#e-long-target-outage)). When the item says the target's secret cannot be read (Secrets Manager out of reach, limiting the calls or failing on its side, or no AWS credentials on this host), the verdict names Secrets Manager or the host's AWS credentials instead, and the item's own note applies: the network path to Secrets Manager (a VPC endpoint or NAT), the instance role and its instance metadata service, or wait a minute; not the target's port |
| `target_credentials` | ✗ | this host could not get the run account's credentials before connecting: an IAM token or the password variable (a secret is `target_secret`, below); the target was not asked | what the item says: for the password variable, `dfr config set-password <NAME>` |
| `target_login` | ✗ | the target refused the run account: credentials, TLS, an unknown database | `dfr config set-password <NAME>` for `password_env`, else `dfr config target.credentials`, `target.tls` or `target.database` |
| `target_secret` | ✗ | the host cannot read the target's secret: AccessDenied, its KMS key refused, or it does not exist (the login itself is not to blame) | what the item prints: for AccessDenied with `target.clone_of`, the clone's script again in the admin shell (`cd ~/dfr-setup && ./dfr-run clone`: it gives the host's role the secret); for a KMS denial, `kms:Decrypt` on the secret's key for the host's role (none of the scripts grants it); for a missing secret, `dfr config target.credentials.secret_arn` |
| `sentinel` | ✗ | restarts are stopped after repeated crashes | [i](#i-restart-stop-after-repeated-crashes-sentinel) |
| `state_store` | ✗ | `_dfr_meta` is missing, or at another schema version | `dfr start`: it prepares the target, or migrates `_dfr_meta` after an upgrade, one way: an older version cannot read it after ([j](#j-upgrading-the-replicator)), after showing it. Newer than this build (a newer build migrated it): install that build again ([j](#j-upgrading-the-replicator), step 2). After a state drop or a teardown (`no replication state: …`): `dfr` |
| `frozen` | ✗ (4) | a rollback froze replication | nothing to start: the target is the application's ([returning to DSQL](#returning-to-dsql-after-a-rollback)) |
| `return_to_dsql` | ✗ | unfrozen after a rollback, and the tables were not loaded from DSQL again | the commands it prints ([returning to DSQL](#returning-to-dsql-after-a-rollback)) |
| `resync_required` | ! | the same, in snapshot mode with an init passed after the unfreeze | once `run` is going, `dfr admin resync --all` |
| `init_not_passed` | ✗ | no init has passed since `_dfr_meta` was created or reset | `dfr start` (init joins it) |
| `kinesis_unreachable` | ✗, cannot tell (3) | Kinesis is out of reach or throttles the calls | try again in a minute; `dfr status` |
| `kinesis_denied` | ✗ | AccessDenied on the Kinesis stream | in the admin shell, the preparation script again: it writes the host's policy (`cd ~/dfr-setup && ./dfr-run prepare`). An explicit deny or a permissions boundary (the item says which): your AWS administrator, no command |
| `kinesis_missing` | ✗ | the Kinesis stream does not exist | `dfr config source.kinesis_stream_arn` |
| `kinesis_error` | ✗ | Kinesis answered with another error | what the item says |
| `stream_identity` | ✗ | init has not recorded the stream identity | `dfr start` (init joins it and records it) |
| `stream_replaced` | ✗ | the CDC or Kinesis stream is another than init recorded | [f](#f-cdc-stream-failed), steps 3 and 4 |
| `other_setup` | ✗ | the recorded identity is of another DSQL cluster or engine | `dfr admin state reset`, then `dfr start` |
| `other_setup_existing` | ✗ | with `target.existing`: the database's `_dfr_meta` (its stream identity or its cached DSQL catalog) is another dfr deployment's | one dfr deployment per database: give this one a database of its own; no `admin state reset` ([using an existing database](#using-an-existing-database)) |
| `config_not_checked` | ✗ before the first start, ! after it | the configuration differs from the one init checked (the sections are named) | `dfr start`: init checks the change, then it starts or restarts `run`, behind one question |
| `config_unrecorded` | · | an init of an earlier version recorded no configuration | `dfr init` |
| `target_changed` | ✗ | `target.host` reaches another cluster than the first init recorded: they share no instance | `dfr config target.host`: which file sets it ([configuration files](#configuration-files-configd)) |
| `target_unsure` | ! | the server cannot tell whether it is the recorded cluster (a failover with the members unknown, or a target that is not Aurora at another address) | `dfr config target.host`; `rollback --apply` refuses it until `--force` ([k](#k-rolling-back-to-aurora)) |
| `target_not_clone` | ✗ (first init) | `target.host` came from `50-clone.yaml`, and its writer is not an instance of the clone `dfr setup clone` made | `dfr config target.host` |
| `target_manual` | ! (first init) | `target.host` was not written by `dfr setup clone` | check that it is the clone made at the cut over |
| `target_existing` | ✓ (first init) | `target.existing` names the database: no clone to check, and the teardown leaves it and its data | nothing |
| `catalog_empty`, `catalog_other_cluster` | ✗ | the cached DSQL catalog is empty or another cluster's | `dfr start` (init joins it and caches it again) |
| `infeasible` | ✗ | tables cannot be replicated and `mapping.on_infeasible` is `fail` | `dfr check --verbose` (why), then fix them or `dfr start --exclude-unsupported-tables` ([c](#c-adding-and-excluding-tables)) |
| `triggers` | ✗ | a MySQL trigger on a replicated table would fire | `dfr start`: init saves and drops it, named in its preview |
| `existing_triggers` | ! (`dfr init`) | with `target.existing`, MySQL: saved triggers whose definer is another account than the init account; the teardown and a rollback create each again only as its own definer | nothing now; if that account may not, their statements are printed for the database's owner ([using an existing database](#using-an-existing-database)) |
| `trigger_lock_wait` | ✗ (`dfr init`) | with `target.existing`, MySQL: a `DROP TRIGGER` waited 10 seconds for a transaction on its table; the trigger is still there, those saved before it stay saved | the command it prints (init again) when the table is quiet |
| `mapping` | ✗ | another problem with the mapping run would start with | what the item says |
| `dlq_threshold` | ✗ | pending dead letters at or over `policy.dlq_threshold` (a resync's do not count) | [h](#h-dead-letters) |
| `out_of_retention`, `never_read_expired` | ✗ | a shard's oldest unapplied record may have expired from Kinesis | [g](#g-kinesis-retention-exceeded) |
| `declared_trim_horizon` | ✗ | a declared baseline (a clone) would be read from the trim horizon: no `baseline.start: at-timestamp` with `cutover_at` | made by `dfr setup clone`: its script again in the admin shell (`cd ~/dfr-setup && ./dfr-run clone`), then `dfr start`; else `dfr config set baseline.start=at-timestamp baseline.cutover_at=<cut over time>`, then `dfr start` |
| `cutover_ahead` | ! (`dfr init`, `dfr check`, `config set`; ✗ under `init --strict`, exit 1) | `baseline.cutover_at` is later than this host's clock plus 5m: run would skip what is written before it | set the time the clone was made: `dfr config set baseline.cutover_at='<cut over time>'` (for example `2026-12-03 04:59 UTC`), then check again |
| `cutover_before_stream` | ! (`dfr init`, `dfr check`, `config set`; ✗ under `init --strict`, exit 1) | `baseline.cutover_at` is before the Kinesis stream was created (declared baseline only): no record holds the changes in between. It replaces the warning that the CDC stream was created after `cutover_at` | if the time is wrong, set the time the clone was made (`dfr config set baseline.cutover_at='<cut over time>'`); for a clone that old, load every table again once `run` is going (`dfr admin resync --all`) |
| `start_soon` | ! | under 24 hours left before records a never-read shard needs can expire | `dfr start` now |
| `running` | · | `run` holds the lease | nothing: `dfr status` |
| `cdc_stream_failed` | ✗ (`dfr init`, `dfr check`) | the CDC stream is FAILED: it cannot recover | a new CDC stream into the same Kinesis stream, in the admin shell (`cd ~/dfr-setup && ./dfr-run stream`), then the commands the item prints ([f](#f-cdc-stream-failed)) |
| `new_tables` | ! (`dfr init`, `dfr check`) | DSQL has tables the target does not have: a rollback loses their rows | the commands it prints: create and copy them, or leave them out on purpose |
| `drop_marker` | ✗ (`dfr check`) | the record of a state drop on this host cannot be read | what the item says |
| `state_dropped` | ✗ (`dfr start`, `dfr check`) | this target's replication state was dropped (`dfr admin state drop`): a start does not prepare it again by itself | the commands it prints ([returning to DSQL](#returning-to-dsql-after-a-rollback)) |
| `taken_down` | ✗ (`dfr start`) | a teardown is recorded on this host (also after a configuration installed again, until the new preparation) | `dfr`, which says what is left or, configured again, gives the preparation ([m](#m-taking-the-fallback-down)); `dfr start` names it (`see what is left of the teardown`, or `configured again since: see the next step (the preparation)`), the AWS part while the Kinesis stream is there after the clone, and `(getting started, Taking the fallback down)` once both parts are done |
| `init_timeout` | ✗ (`dfr start`) | start's preparation (init) did not finish in 30 minutes; it may still be running on the target | wait for it, then `dfr check` before starting again |
| `check_failed` | ✗ (`dfr start`) | a check start runs printed no result | `dfr check` |
| `baseline_mismatch` | ✗ (`dfr start`, `dfr init`, `dfr check`) | the first init's row counts differ between DSQL and the target: `each by a few rows more in DSQL` (likely the application's writes since `cutover_at`), or `not only by a few rows more in DSQL` (the clone is probably not from the cut over) | a few rows more: the command it prints, `dfr start --accept-row-count-mismatch` (verification compares every row later); otherwise make the clone again from the cut over, or accept the counts and reload those tables once `run` is going ([b](#b-start-order-around-the-cut-over), step 6) |
| `existing_rows` | ✗ (`dfr init`, `dfr check`, before the first init; ! with `--accept-target-rows`) | with `target.existing` and `baseline.mode: snapshot`: replicated tables on the database hold rows; the first load replaces them with DSQL's and deletes the rows DSQL lacks | to replace them, the command it prints (`--accept-target-rows`); if the database held what DSQL held at the cut over, the declared baseline instead ([using an existing database](#using-an-existing-database)) |
| `existing_fk_children` | ✗ (as `existing_rows`) | with `target.existing`: tables outside the replication have foreign keys to replicated tables; foreign keys are not checked while replicating, so their rows are not deleted with the rows they reference | if that is meant, the command it prints (`--accept-target-rows`) |
| `conversion_failed` | ✗ (`dfr start`, `dfr run --dry-run`) | the 30-second sample (or the dry run) found records the mapping or the policy cannot convert | fix the mapping or the policy (`policy.lossy`, `policy.fractional_seconds`, `policy.zero_date`), then `dfr start` again; in a terminal `dfr start` asks `force` to start anyway (`run` sets them aside as dead letters) |
| `unparseable` | ✗ (`dfr start`, `dfr run --dry-run`) | records that are no CDC record `run` can read | `run` would set them aside as dead letters ([h](#h-dead-letters)); `--verbose` shows each record's error |
| `unmapped_tables` | ! (`dfr run --dry-run`) | records of tables the DSQL catalog cache does not know | `run` reads the catalog again when it meets them; a table created in DSQL after the cut over is not replicated until it is added ([c](#c-adding-and-excluding-tables)) |
| `no_records` | · (`dfr start`), ! (`dfr run --dry-run`) | no CDC record of a replicated table was read, so the conversion was not tried | nothing for the start, which goes on; to try it, write a test row in DSQL, then `dfr run --dry-run --duration 2m` |

To prepare the target without starting replication, `dfr init` does it alone, after the same `init would
change:` list and question (`--verbose` says so at the item).

The plan's codes that mean "init has not prepared this" (`state_store` missing or at another
version, `init_not_passed`, `stream_identity` unrecorded, `config_not_checked` before the start)
become that item; `dfr check --verbose` lists which, and `--json` keeps each code. Before the
clone it is `[no_clone]` (below). Once prepared, `dfr check` skips the row
counts (the first init's counts are the gate) and says `check: run would start; init's checks
pass`. It takes init's options (`--accept-row-count-mismatch`, `--exclude-unsupported-tables`,
`--accept-inactive-slots`, `--accept-rds-superuser`), so it answers for the start that would
give them. `dfr run --check --json` is the same judgement for scripts and for `dfr start`'s
child; typed without `--json`, run notes that `dfr check` runs it and init's checks.

Before the clone (`target.clone_of` set and no `config.d/50-clone.yaml`: the clone's script has
not run) there is no target. This is planned, not a failure: the screens say "not yet". `dfr
check`, `dfr init`, `run --check` (`dfr start`'s child) and `dfr run --dry-run` open no
connection and show one item, `✗ prepared  not made yet: ... [no_clone]`, exit 1, and its step,
the clone's script (`cd ~/dfr-setup && ./dfr-run clone`), as the screen's `next:` (as status
gives it; `--json` keeps the item's commands); their verdicts are `check: run would not start
yet: no clone yet`, `init cannot run yet: no clone yet` and `dry run cannot run yet: no clone
yet`. `dfr start` shows it and starts nothing (`not started yet: no clone yet (nothing
changed)`). `dfr status` says
`UNAVAILABLE  not yet: no clone (it is made on the cut over day)` (exit 3); `--verbose` adds the
files it looked for.

Before the clone these commands, and `dfr status`, first ask what `dfr` asks: they read the
Kinesis stream and its CDC stream as the host (at most 5 seconds; the target is never opened).
While the AWS preparation is not done, the item is `[aws_missing]` or `[cdc_not_active]` and the
next step is the preparation (the bootstrap block for CloudShell, or `cd ~/dfr-setup &&
./dfr-run prepare` once a preparation was printed on this host; a CDC stream that failed: `cd
~/dfr-setup && ./dfr-run stream`), not the clone; status says `UNAVAILABLE  not yet: the AWS
preparation is not done (…)`. When the admin shell's tools are older than the host's, the
clone's script comes after the tools-only block, as `dfr` gives it. When the read does not answer
in time, the next step is `dfr` itself (`see the next step`); Ctrl-C while it waits stops the
command (`stopped (Ctrl-C): nothing changed (it only reads)`, exit 130). A teardown's record that
stands is no plan: they say `no clone: a teardown is recorded on this host` (no "yet") with `dfr`,
which says what is left; once its AWS part is done and the configuration was installed again
since ([m](#m-taking-the-fallback-down)), they give the preparation, as `dfr` does. `dfr status
--watch` reads it once and keeps that answer: run it again after the step.

The commands that need the target refuse before they read a credential, exit 2: `dfr verify`,
`dfr shell target`, `dfr admin resync --all` (any form), and the admin verbs `checkpoint`, `dlq`,
`mapping`, `transactions` and `state`; `dfr status --tables` too, exit 3:

```
$ dfr verify
no clone yet: no target to connect to
  why: the clone's script makes it and tells this host its endpoint
       target.clone_of is app and config.d/50-clone.yaml is not there

  next: [admin shell] create the clone once the migration's replication has
        stopped (getting started, Create the clone):
    cd ~/dfr-setup && ./dfr-run clone
```

`dfr shell dsql` opens without reading the freeze. `run` and `dfr rollback` are never refused by
this test (a clone made by hand still works): only when opening the target has failed does their
error become `no clone yet`, with `opening it said:` and the open's own error; for `run` that is
exit 2, not restarted and not counted as a crash. `dfr teardown` before the clone takes only the
preparation down ([m](#m-taking-the-fallback-down)).

After the clone and before the first `dfr start`, `_dfr_meta` is not on the target yet. `dfr
status`, `dfr rollback --dry-run` and the admin verbs say so as "not yet", with the start:

```
$ dfr status
UNAVAILABLE  not yet: the clone is configured; replication has not started

next: prepare it and start replication; it asks first
(getting started, Start replication):
    dfr start
```

After an upgrade whose version needs `_dfr_meta` migrated, they say `the target was prepared by
an older version`, with `dfr start` too, and their `next:` says the migration is one way
(`migrate _dfr_meta and start replication, one way: an older version cannot read it after; it
asks first`; a rehearsal's: `migrate _dfr_meta with its init, one way: …`;
[j](#j-upgrading-the-replicator)). `--verbose` adds what
was read (`_dfr_meta does not exist on the target`, or both schema versions); `--json` keeps it
as the error's `why`. `dfr check` shows both as its `✗ prepared` item (above). With `_dfr_meta`
gone after `dfr admin state drop` or a teardown's host part ([k](#k-rolling-back-to-aurora),
[m](#m-taking-the-fallback-down)) it is no first start: they say `no replication state: a state
drop or a teardown is recorded`, with `dfr`, which says what follows.

The target checks ([b](#b-start-order-around-the-cut-over), step 6) use only SQL the clone
answers: the host has no RDS permission. The first init that passes records the cluster's
instances; a failover changes the writer, but the member set survives one. Later inits, `run`
and `rollback --apply` refuse when the recorded members and the current ones are both known and
share no instance.

### (d) Run is not running (process_down)

`process_down` means the lease heartbeat is older than `lease.ttl_seconds` (60 s by default). The lease is a row
in `_dfr_meta` that the running `run` renews every 20 seconds (a third of `lease.ttl_seconds`), so that only one
replicator writes to the target. Its action follows the unit (the `Service` row of `status --verbose`): never
started, disabled, stopped with exit 2 (`see what stops it, then start it`: `dfr check`, then `dfr start`), or
restarted by systemd after a crash (`dfr logs --errors`). If `sentinel` is listed above it, read
[i](#i-restart-stop-after-repeated-crashes-sentinel) first: `dfr start` clears the restart stop, after showing
why it was there. `dfr start` checks first, and says why when it does not start. If another host should run the
replicator, make sure the old one is stopped: only one replicator may write to a target
([replacing the host](#replacing-the-host)).

```bash
dfr status
dfr check
```

After an EC2 restart systemd starts `run` again. If the instance is the same, it takes the lease over at once;
another instance waits until the lease has gone `lease.ttl_seconds` without a heartbeat. Every shard resumes from
its checkpoint; the last batch before the crash is either committed (and its records lose to themselves under
last-writer-wins) or applied again.

### Replacing the host

To move the replicator to a new EC2 instance (a lost host, or another instance type):

1. Give the new instance the same instance profile (role) and security group as the old one: the
   host's policies are on the role, and the clone lets the security group in on its port. It must
   be a Session Manager managed node too ([a](#a-infrastructure)).
2. Make sure the old host is stopped (`dfr stop --disable` on it, or the instance stopped): only
   one replicator may write to a target.
3. Install the replicator on the new host ([a](#a-infrastructure), step 1).
4. Restore the configuration: `config.yaml`, `config.d/` (the clone's `50-clone.yaml` and your
   `90-local.yaml`) and the environment file, root:dfr 0640 in `/etc/dsql-fallback-replicator/`
   (`config.d/` 0750). Keep copies of them off the host for this, or at least the output of
   `dfr config --changed --json`, from which `config set` writes the values again. With
   `password_env`, `dfr config set-password <NAME>` writes each password again.
5. Check and start it. `_dfr_meta` is on the target, so the new host goes on from the
   checkpoints. The old host's lease has to expire first: `run` on the new host waits until it
   has gone `lease.ttl_seconds` (60 s) without a heartbeat.

   ```bash
   dfr config
   dfr check
   dfr start
   ```

   then:

   ```bash
   dfr status --watch
   ```

6. In the admin shell, get the preparation script from the new host and run it once more. Run the
   bootstrap block ([a](#a-infrastructure), step 3) with the new instance id: `dfr setup` typed
   in a terminal on the new host prints it filled in, or put the new id in `I=`. It is
   idempotent: it finds the streams, the role and the policies there already (it shows them and
   asks before it runs), and writes `dfr-fetch` and `dfr-run` again with the new instance id, so
   the later scripts (the clone's, `stream`, `teardown`) come from the new host.

### (e) Long target outage

While the target is down, `run` retries with backoff and Kinesis keeps the records. Nothing is
lost as long as the outage is shorter than the Kinesis retention period. `status` shows
"Safety margin": `headroom_low` below 50% of the retention, `headroom_critical` below 10%.
While the target does not answer, `status` cannot read the replication state (`_dfr_meta`): it
shows what `run` last saw (from its copy of the status in the state directory) and exits 3:

```
$ dfr status
UNAVAILABLE  the target does not answer:
             status cannot read the replication state
  cannot connect to the target app-fallback.cluster-x:5432/app as dfr_run:
    connection to server failed: timeout expired (12:40 UTC)
  last seen by run 12:39 UTC (31s ago): lag 1.8s · 0 held · 0 dead letters

next: run retries the target without a limit; if it stays out of reach, see
what run logs:
    dfr logs --errors

More: dfr status --verbose
```

1. Bring the target back (or fix whatever stops writes: storage full, read-only after a
   failover, credentials).
2. `run` catches up by itself; backpressure keeps memory under `concurrency.memory_limit_bytes`.
3. If the headroom will not last, raise the retention now
   ([retention](#downtime-tolerance-and-kinesis-retention)). Raising it protects records that are
   still in the stream.
4. If it ran out, go to [g](#g-kinesis-retention-exceeded).

When it is not the target that does not answer but what its credentials come from, the screen
says which, with its own next step, and `run` retries it the same way:

- Secrets Manager (the target's secret): `UNAVAILABLE  Secrets Manager does not answer: status
  cannot read the target's credentials`, the secret's name and Region with the error, and
  `next: run retries it without a limit; if it lasts, check the network path to Secrets Manager
  and the instance metadata service, and see what run logs:`.
- The host's own AWS credentials (`Unable to locate credentials`: the instance metadata service
  gave none), which the secret's read and an IAM token both need: `UNAVAILABLE  the host's AWS
  credentials cannot be read: status cannot sign in to the target`, and `next: run retries them
  without a limit; if it lasts, check the instance metadata service and the host's instance
  role, and see what run logs:`.

`run` retries without a limit while connections are refused or time out, and while the endpoint
answers as a read-only instance (a failover in progress): every pooled connection is dropped and
the next ones resolve the writer endpoint again. If its lease heartbeats fail for longer than
`lease.ttl_seconds`, `run` exits with code 1 and systemd restarts it every `RestartSec`; these
exits do not count toward the restart stop. An authentication failure is retried once with the
credentials read again (a rotated password), then stops `run` with an exit that counts, so
systemd restarts it every `RestartSec` until the restart stop (the sentinel) stops it. Fix the
secret, or with `password_env` the environment file ([database accounts](#database-accounts)):
the next start reads it. If `dfr status` shows `sentinel`, `dfr start` clears the restart stop
after showing why it was there ([i](#i-restart-stop-after-repeated-crashes-sentinel)).

### (f) CDC stream FAILED

A FAILED CDC stream cannot recover. `run` keeps applying what the stream delivered before it
failed, then exits with code 2 (`stream_failed`). Changes committed in DSQL between the failure
and a new stream are never delivered: the tables must be reloaded. `status` gives the steps
under `stream_failed`: the admin shell's command (step 2), then, under `then: [host]:`, the
host's (steps 3 and 4).

1. Read the cause: `aws dsql get-stream --cluster-identifier ... --stream-identifier ...`
   (`statusReason.error`). Fix it (role trust policy, Kinesis permissions, KMS key, capacity).
2. In the admin shell, create a new CDC stream into the same Kinesis stream:

   ```bash
   cd ~/dfr-setup && ./dfr-run stream
   ```

   `dfr` alone on the host prints this command while the CDC stream is not ACTIVE. The script
   passes over the FAILED stream, which stays until you delete it
   (`cd ~/dfr-setup && DELETE_FAILED=yes ./dfr-run stream` deletes it), creates the new one with
   the CDC role of [a](#a-infrastructure) (`CDC_ROLE=<name>` takes another), waits until it is
   `ACTIVE`, and ends with the host's next commands and `CDC stream ready: <id>`. Run again (after
   a Ctrl-C at the wait, say), it keeps a stream into the Kinesis stream that is not FAILED
   (`there already`) and creates none, on a terminal too. Those commands
   (steps 3 and 4) are needed only if replication had started on the old stream: before the first
   start nothing else is. With `source.cdc_stream_id` in the configuration, set the new identifier
   (`dfr config set source.cdc_stream_id=<id>`, which the script prints first); left out, step 3
   finds it by the Kinesis stream. Without the Kinesis stream or the CDC role it stops with the
   preparation's run line (`cd ~/dfr-setup && ./dfr-run prepare`), which creates them.
3. On the host, accept the new stream and read all it holds (it shows each shard's reset and
   asks):

   ```bash
   dfr admin checkpoint reset --all --to oldest --accept-stream-replaced
   ```

   `oldest` is always correct (records read again lose to newer changes). To read less, give
   `--to` a time shortly before the old stream failed instead: dfr's own form, as `dfr admin
   checkpoint` shows a time (`--to '2026-12-03 04:59 UTC'`), or ISO 8601 with `Z` or an offset. A
   time with no timezone is refused, never read as UTC, with the same command and the time in UTC
   (without `--yes`); a time without a date (`04:59 UTC`) or a relative one (`30m ago`) is
   refused too.
4. Start `run`, then reload every replicated table while it runs
   ([reloading tables](#reloading-tables-admin-resync)), and verify:

   ```bash
   dfr start
   ```

   then:

   ```bash
   dfr admin resync --all
   ```

   then:

   ```bash
   dfr verify
   ```

   Each shows what it changes and asks, so each is a block of its own. `run`, `status` and the
   errors about a replaced stream print steps 3 and 4 in this order (without `dfr verify`).

### (g) Kinesis retention exceeded

When records after a checkpoint may have expired, `run` stops instead of reading on and
silently skipping them (Kinesis does not report trimmed records), with exit code 2: a restart
would stop the same way, so systemd does not restart it. `status` shows `headroom_expired`, and
`dfr check` `out_of_retention` (or `never_read_expired` for a shard never read).

1. Read from what Kinesis still holds:

   ```bash
   dfr admin checkpoint reset --all --to oldest
   ```

   then:

   ```bash
   dfr start
   ```

   `--shard <id>` in place of `--all` resets one shard.
2. Reload the tables whose changes may be missing ([reloading tables](#reloading-tables-admin-resync))
   and verify. Which ones the expired records touched is not known, so `status` names every
   table (`--all`); name fewer (`--tables <tables>`) only if you know:

   ```bash
   dfr admin resync --all
   ```

   then:

   ```bash
   dfr verify
   ```

The reset never clears watermarks, so nothing older overwrites newer data. After a reset, the
retention check counts from the reset: the operator has accepted what was lost before it.

### Reloading tables (admin resync)

`admin resync` makes tables equal to DSQL: for each table it reads DSQL's rows at one time T,
replaces the target's rows with them, and deletes the target rows DSQL lacks, while `run` keeps
replicating. Last-writer-wins keeps any change `run` applies after T, so a resync next to `run` is
safe. `--tables a.b,c.d` names the tables (DSQL names), `--all` takes every replicated one.

In a terminal, it shows its preview, the overwrite first, and asks, then runs in the background
as a systemd unit of its own (`dsql-fallback-replicator-resync`, named with `--verbose`), as the
service user, and returns at once; a closed terminal does not stop it:

```
$ dfr admin resync --tables app.orders
resync would replace app.orders with DSQL's rows (about 1,000,004 rows);
run keeps running
  ! overwrites  every column takes DSQL's value, NULLs included, and the
                target rows DSQL lacks are deleted: only when DSQL holds the
                right data
                (getting started, When verification reports differences)

Type yes to overwrite app.orders on the target (in the background; dfr
status follows it): yes
started: app.orders is reloading from DSQL in the background

next: wait until status says READY (Ctrl-C stops only the wait):
    dfr status --wait --timeout 24h
```

Without a terminal (a script), `--yes` runs it in the foreground, so the script waits for its
result and its exit code; without `--yes` it previews (`dry run: nothing changed`) and exits 2.
Only one resync runs at a time: a second one refuses with `dfr status`. A rollback or a
teardown in progress refuses it too, at its start and again right before it records its run
([commands in progress](#commands-in-progress)).

- **Following it.** `dfr status` shows a running resync (`resync_running`, DEGRADED: not safe to
  roll back until it ends) with the tables done, the rows of the current one and, once it can
  tell, how long it has left (`about 40m left`: [reading status](#reading-status)), and
  `status --verbose` its `Resync` row. `dfr logs` shows its lines next to `run`'s, each with
  `resync · ` after the level (`dfr logs --resync`: its lines only), and its end:
  `resync done: 18 tables equal DSQL as of their read`, or the tables that have rows not on the
  target yet (`1 table has rows not on the target yet`), each an item `[resync_incomplete]` with
  its held rows and dead letters and the commands that show them. A `rollback` refuses while it
  runs, or while a table is half-reloaded (`--force` accepts it).
- **Interrupted.** A resync stopped part way (Ctrl-C, a crash, a reboot) leaves its tables
  half-reloaded: `status` is BROKEN (`resync_unfinished`) until it is run again. Run the same
  command again: it resumes a table where it stopped only while that is still correct (the
  interrupted resync's own record, the same mapping and key, updated in the last 7 days, and no
  checkpoint reset, freeze or unfreeze since it started), and otherwise reloads the table from
  the start; the preview says which and why. When every chosen table belongs to one interrupted
  resync, the finished ones are not copied again. `--restart` always starts over.
- **Run's mapping first.** A resync writes a table only with the mapping `run` applies it with:
  otherwise the changes after T would be dropped or written without new columns. When `run`
  maps a table differently (after a change of the target or a `dfr admin mapping refresh`), the
  resync asks `run` to refresh and waits up to 2 minutes (`waiting for run to take the new
  mapping of …`); if `run` does not, it refuses with `dfr start` (which restarts it) and the same
  resync. While
  `run` is not running, it compares with the mapping `run` would start with, and refuses with
  `dfr admin mapping refresh` when they differ.
- **Held rows and dead letters.** Per table the delete phase runs first, then the upsert phase,
  so a UNIQUE value a stale target row holds is freed before DSQL's row needs it. A row the
  target still refuses on a UNIQUE value is held, as `run` holds one ([holds](#holds)): at the
  table's end the resync retries its holds once, and the ones still held get a fresh timeout;
  while a table is reloading `run` times none of them out. The end screen counts held rows and
  dead letters apart from rows kept because `run` changed them later, and a table equals DSQL
  only with neither. A resync's dead letters (a delete included, which `dfr admin dlq replay`
  applies under last-writer-wins) are listed by `dfr admin dlq`; they do not count toward
  `run`'s `policy.dlq_threshold`, but `status` and `rollback` count every dead letter.
- **Verification after it.** A table counts as verified only by a match made after its last
  reload ([verification](#verification)): right after a resync, `READY replication is current;
  19 of 19 tables not verified since their reload`, and continuous verification compares the
  reloaded tables first. `dfr verify --tables <table>` verifies one now.
- **Large tables.** It reads 5,000 DSQL rows at a time and writes them 1,000 per target
  transaction. Each chunk can hold up `run`'s batches briefly when the lease heartbeat is queued
  behind it. On a table whose DSQL key does not start with the target key's columns (a composite
  DSQL key), the delete phase reads the whole DSQL table for each chunk of target keys; the preview
  warns about it with a `CREATE INDEX ASYNC` on the target key's columns in DSQL, which avoids that
  (optional; the printed `dfr shell dsql --write -c "CREATE INDEX ASYNC …"` asks before it runs
  it).
- **The watermark table.** It holds one row per key changed in the last retention + 8 days,
  tombstones included. After a full resync it peaks at one row per replicated row, then drops
  when that set passes the cleanup cutoff together, retention + 8 days later. The cleanup handles
  about 1.2 M keys an hour and pauses while replication lags; the space is reused, not returned
  (VACUUM FULL or pg_repack on PostgreSQL, OPTIMIZE TABLE on MySQL, in a quiet window).

A resync of `--all` that ends with nothing held and no dead letter also completes a return to
DSQL ([returning to DSQL](#returning-to-dsql-after-a-rollback)). On a frozen target it refuses:
the target is the application's.

### (h) Dead letters

A record that cannot be applied goes to the dead-letter queue (`_dfr_meta.dlq`) with its full
original JSON; the batch continues. `dlq_pending` is DEGRADED; at `policy.dlq_threshold`
(default 10 pending, or 0.1% of the last hour) `run` stops (`dlq_threshold`, BROKEN).

1. List them: `dfr admin dlq`, one per line with its DSQL table, key and age, then its
   error; it ends with the replay of the ones shown. `--verbose` adds the error class, shard and
   sequence number, `--json --raw` the record. `--table` takes the DSQL name, as `status` shows it.
2. Fix the cause. The error code says where: a decode or encode error points at the mapping or
   at `policy.fractional_seconds` / `policy.lossy` / `policy.zero_date` (the `lossy_conversion`
   reason of a timestamp with more fractional digits than its column ends with what to change:
   "policy.fractional_seconds: round stores it rounded" or "declare the target column with more
   fractional digits"); a target constraint error (CHECK, NOT NULL, type range) at the target
   table.
3. Apply them again through the normal path. A key that already has a newer change is skipped
   and reported, never overwritten. `--table schema.table` or `--all` in place of `--id` replays
   more; it shows what it would replay and asks for `yes`:

   ```bash
   dfr admin dlq replay --id 17
   ```

   A record that fails again stays one pending row with `attempts` increased.
4. If `run` stopped on the threshold, start it again: `dfr start`.
5. Delete what is settled once you no longer need it:
   `dfr admin dlq purge --replayed` (it asks first: type `purge`). A dead letter older than the
   Kinesis retention is the only copy of its record; keep it until it is replayed or no longer
   needed. A pending one purged (`--id`, `--all`) is a change the target never gets: the purge
   says so before it asks, and in the same transaction as its DELETE records when, by whom, how
   many and the DSQL times of the changes, per DSQL table (`_dfr_meta.status_cache`, key
   `dlq_purges`; a dead letter whose table the stored catalogs do not name back, or a purge
   without stored catalogs, counts for every table, `"*"`). From then the table is not verified
   since the dead-letter purge: `dfr status` says so (`Last verified … · not verified since the
   dead-letter purge: app.orders`; in the JSON `verify.purge`, `{"at", "by", "tables"}`), and
   `dfr rollback` fails its verified check (`1 table is not verified since the dead-letter purge
   at 10:04 UTC by alice (3 changes never applied): app.orders`, `→ verify it`); its dead letters
   check says `none pending; 3 purged unapplied 10:04 UTC by alice`. A match with DSQL as of a
   later time (`dfr verify --tables schema.table`), or a reload that finished after the purge,
   clears it; `--force` accepts it, and the rollback's record keeps the check. A purge between
   the rollback's checks and its freeze refuses the rollback (`now: 3 dead letters purged
   unapplied since the checks: by bob at 10:06 UTC`), `--force` or not.

### Incomplete transactions

`incomplete_tx` (BROKEN): a DSQL transaction had more records than arrived within
`evidence.ledger_open_timeout_seconds` of stream time. Part of that transaction is on the
target, part is not.

1. `dfr admin transactions` lists them with their tables and first arrival, and prints
   the replay of each table from a minute before that arrival, ready to run; a second `next:`
   (`or, once the cause is known, acknowledge them instead`) gives the ack. `dfr admin checkpoint`
   shows where each shard reads, `--verbose` with its sequence number and lease owner.
2. If the missing records are still in Kinesis (a reader problem), run those replays (or replay
   a shard range, or one key with `--pk`); checkpoints do not move and the ledger entry
   completes. Records already applied lose to newer changes. Each replay reads its range first,
   shows how many records it would apply again and asks `yes`, so each is a block of its own. A
   table from a time, in dfr's form (`'2026-12-03 04:59 UTC'`) or ISO 8601 with `Z` or an offset,
   as `--to` of [f](#f-cdc-stream-failed) takes it:

   ```bash
   dfr admin checkpoint replay --table schema.table --since '<time>'
   ```

   or a shard's range:

   ```bash
   dfr admin checkpoint replay --shard <id> --from <sequence> --to <sequence>
   ```

3. If they are gone, reload the affected tables ([reloading tables](#reloading-tables-admin-resync)),
   verify, then acknowledge: `dfr admin transactions ack --tx <id>` (or `--all`; it asks first).

### (i) Restart stop after repeated crashes (sentinel)

After `policy.crash_loop_limit` (5) fatal exits in a row, `run` writes a sentinel and then refuses to start (exit
code 3), so a restart loop cannot hide a persistent fault. `status` says
`replication is not running; restarts are suppressed` and shows `sentinel` (`--verbose` lists it above
`process_down`) with how many fatal exits in a row, the time of the last one and its error, for example `5
consecutive fatal exits, the last at 2026-11-14 05:02:11 UTC: FatalApplyError: the target rejected a batch:
mysql:1142 — INSERT command denied to user 'dfr_run'@'10.0.1.5' for table 'orders'`. A `run` that keeps
replicating for 10 minutes sets the count back to 0.

1. Find the error: `status` prints the command with the time of the last fatal exit filled in,
   for example `dfr logs --since '2026-11-14 05:02:11 UTC'`. The last exit's error block and its
   `run stopped after a fatal error` event follow that time.
2. Fix it.
3. Start the service again: `dfr start` clears the sentinel itself. It first shows why restarts
   were stopped (how many fatal exits, the last one's time and error, and the `dfr logs` command
   for them), checks as `run` would, and asks `Type yes to clear the restart stop and start
   replication`; it clears nothing and starts nothing when the check says no. `dfr check` says
   whether `run` would start now, without changing anything:

   ```bash
   dfr check
   dfr start
   ```

   then:

   ```bash
   dfr status
   ```

   ```
   $ dfr start
   start: restarts were stopped after 5 fatal errors (the last at
   2026-12-03 04:10 UTC: the target rejected a batch: mysql:1142 — INSERT
   command denied to user 'dfr_run'@'10.0.1.5' for table 'orders')
     ! restarts  starting clears the stop: fix the cause first
                 → what run logged since then:
       dfr logs --errors --since '2026-12-03 04:10:00 UTC'

   would change:
     clear the restart stop, then start replication (also at boot)

   Type yes to clear the restart stop and start replication,
   or press Enter to stop:
   ```

The sentinel belongs to the service user; `dfr start` clears it as root through the wrapper. `run
--reset-crash-limit` still clears it alone (it asks too, and notes that `dfr start` clears the
restart stop itself now). A `status` that cannot read the sentinel's line shows `sentinel` without
it and says that `dfr status` (as the service user) shows when and why.

Not counted: exits because the target, Kinesis, Secrets Manager or the instance credentials could not be reached,
or AWS throttled the calls, a restart's during the outage included (an outage alone never writes the sentinel,
[e](#e-long-target-outage)); a standby refused the lease ([d](#d-run-is-not-running-process_down)); and the stops
every start would meet again, configuration errors among them (exit code 2, which systemd does not restart):
[why run does not start](#why-run-does-not-start) lists each with what to do, then `dfr start`. Each counted exit
logs an ERROR event, `run stopped after a fatal error`, and, with an SNS topic, sends a notice, the last one
titled `restarts suppressed`.

### Other status reasons

#### Changes not flowing (`canary_stalled`)

Every `evidence.canary_interval_seconds` (10 s) `run` updates a row in DSQL
(`<canary_schema>._dfr_canary`) and waits for it to arrive through the CDC stream.
`canary_stalled` means a successful write has not arrived for `evidence.canary_stall_seconds`
(300 s) and nothing explains it: no row was applied in the last minute, or every shard is
current. While rows are being applied and a shard is behind, a missing canary waits in that
backlog: the verdict is DEGRADED (`canary_lag`, `shard_behind`), `CanaryStalled` stays 0 and the
log says "canary delayed". So BROKEN here means something between DSQL and the target
stopped. Check, in order: the CDC stream status
(`aws dsql get-stream`), the CDC stream's metrics in CloudWatch (`AWS/AuroraDSQL`: `IsImpaired`
and `BehindSourceLag`, by `ClusterId` and `StreamId`), `status --verbose` (shards and their lag),
and `run`'s logs (`dfr logs --errors`).

#### Lag (`canary_lag`)

The replication lag is at least `rollback.lag_threshold_seconds` (5 s): the last canary arrived
that late, or a canary written since has not arrived yet and is already that late (`status`
reads the canary row itself, so the value is current even between `run`'s status updates). It
is also the current RPO: what a rollback right now would lose. Usually a write burst; it clears
when `run` catches up. If it persists, look at `CommitSecondsMax` and the target's load, and
consider a higher `concurrency.workers`. `run` runs one worker per shard up to that limit; beyond
it, a worker takes turns over several shards. An on-demand stream starts with 4 shards and splits
under load: at its next shard discovery (every 60 s) `run` starts workers until it has one per
open shard of the stream, up to the limit (log `workers added`), so set it to the shard count you
expect at peak. Workers are not stopped when shards close or merge. The `alive` log line and
`status --json` (`process.workers`) give the count `run` last reported: up to 60 s old, and like
`pid` it stays after `run` stops. Each worker can hold a batch and a target connection:
`concurrency.workers` × `concurrency.batch_bytes` must fit in half of
`concurrency.memory_limit_bytes`, and the pool opens up to `concurrency.workers` + 2 target
connections (the lease heartbeat and verification have their own).

`shard_behind`: one shard is more than the threshold behind the stream tip (Kinesis
`MillisBehindLatest`), even if the canary is not. The canary travels on one shard, so it does not
show a single slow or throttled shard. `status --verbose` shows which one. `rollback` refuses
until every shard has caught up.

#### Canary writer

`canary_writer`: the canary row cannot be written to DSQL, so the lag is not measured. The `Lag`
row shows `not measured` (the JSON keeps the last figure in `lag.canary_seconds`). The reason
gives the writer's error, the last lag measured before the writes failed, and how far behind the
furthest shard is (while `run` is not running, that no shard lag is current). During a DSQL outage,
the usual reason to roll back, this is expected: decide on the shard lag instead
([k](#k-rolling-back-to-aurora), step 3). `status --verbose` lists each shard as `closed (fully
consumed)`, `waiting for parent` (read after its parent), `behind <lag>` (its lag now), `open` (no
reader has measured it yet, so it is not known to be current), or `not measured (run down)` (`run`
is not running, so its last figure is not the lag now). An open shard is one that is neither
closed nor waiting for its parent. When every open shard shows `behind 0.0s`, everything that
reached Kinesis has been applied. Otherwise (DSQL is up) check the DSQL role
(`source.database_role`): `dsql:DbConnect` on the instance role (`dsql:DbConnectAdmin` when the role is
`admin`), and USAGE on the canary schema.

`canary_unmeasured`: `run` is running but no canary has reached the target yet, so the lag is
unknown. Right after the first start this clears within a minute. If it stays, the canary is
written but not delivered: treat it like `canary_stalled`.

#### Holds

`hold`: the target refused a record because another row already has its value in a UNIQUE
constraint that is not the primary key. The record waits in `_dfr_meta.hold` and is retried
every 5 to 60 s. Most holds are one of two cases, and they need different things from you:

- **A change on its way: wait.** The change that frees the value (an update or delete of the
  other row) is in a later batch or on another shard. The hold clears by itself, usually within
  a minute or two; while `run` catches up (`canary_lag`, `shard_behind`) it can last until the
  slow shard is read.
- **A value DSQL accepted twice: it does not clear by itself.** The target has a UNIQUE
  constraint that DSQL does not (the migration could not carry it), or, on a MySQL target, the
  column's collation treats two values as equal that DSQL keeps apart (case, trailing spaces).
  No change already on its way frees it. After `policy.hold_timeout_seconds` (default 1 h) the
  record becomes a dead letter.

A third, rarer cause: the change that frees the value is itself a dead letter (`dfr admin dlq`
shows it); replaying it ([h](#h-dead-letters)) frees the hold.

The age of the oldest hold usually tells them apart (`status`: `Not applied yet ... ...
(oldest 2m 10s)`; `rollback` prints it next to the timeout). A hold older than a few minutes while
there is no lag is most likely a value DSQL accepted twice:

1. `dfr status --verbose` lists the oldest holds with their target table, key and constraint.
   The key is cut at 30 characters (a UUID key is cut off); a composite key's values are
   separated by U+001F, and a key over 640 characters is a hash. The full key and the record
   itself are in `_dfr_meta.hold` (`table_key`, `pk`, `raw_json`).
2. `dfr verify --tables schema.table --pk <value> --show-values` shows the held row's values
   in DSQL. `--tables` is the DSQL table, and `--pk` is given once per key column, in key order.
   The other row is the one with the same value in the constraint's columns.
3. Decide with the application owner:
   - fix the data in DSQL: change or delete one of the two rows. The change comes through the
     stream and the hold clears on its next retry;
   - or review the target constraint: if the application no longer guarantees it, drop it on
     the target; the next retry applies the record.
4. After the timeout the hold is gone and `dfr admin dlq` shows the record as
   `unique_conflict_timeout`. Fix it as in step 3, then replay it with the id the list shows:
   `dfr admin dlq replay --id 17` ([h](#h-dead-letters)). Replayed before the fix, it is held
   again for another timeout. Timed-out holds count as dead letters: when they reach
   `policy.dlq_threshold`, `run` stops (`dlq_threshold`). With many such holds, fix the
   duplicates before the timeout.

The timeout counts stream time: while `run` is stopped or behind, a hold can be older than the
timeout and still wait; it becomes a dead letter once every shard has been read that far. Until
the record is applied, its row differs from DSQL: continuous verification reports the table
(`verify_mismatch`) and `rollback` refuses (holds, then dead letters).

#### CDC stream IMPAIRED

DSQL retries the failing record and keeps delivering the others; the stream returns to ACTIVE
once the cause is fixed. `aws dsql get-stream` gives `statusReason.error`:
`KINESIS_THROUGHPUT_EXCEEDED` (capacity), `ROLE_ACCESS_DENIED` (trust policy),
`KINESIS_ACCESS_DENIED` (`kinesis:PutRecord(s)`), `KINESIS_KMS_ACCESS_DENIED`,
`KINESIS_OVERSIZE_RECORD` (`aws kinesis update-max-record-size --max-record-size-in-ki-b 10240`),
`CLUSTER_CMK_INACCESSIBLE`. If it lasts beyond DSQL's failure threshold the stream FAILS
([f](#f-cdc-stream-failed)).

#### Verification

`run` compares every replicated table with DSQL once per `verify.interval_seconds` (1 h),
skipping while any shard is more than `concurrency.background_pause_lag_seconds` (default 300 s)
behind. A round that paused because replication fell behind goes on with
the next table as soon as replication is current again, and after an error with the table that
failed; `status` shows `round: N of M left` meanwhile. `verify_mismatch`: tables differed from
DSQL at their last verification; the reason names the first three (`status --json` names up to 20
in `verify.mismatching_tables`) and `Last verified` shows `N differ now`. With
`observability.sns_topic_arn`, `run` notifies with the names, although the verdict stays
DEGRADED, and the `VerifyMismatchTables` metric counts them. Check one table with
`dfr verify --tables schema.table --wait-for-replication` once nothing has written to DSQL for
five minutes (it waits for a canary written after its read, which shows that one shard got past
the read, not all of them). A difference that remains then is real: `dfr verify --tables
schema.table --pk <value> --show-values` shows one row, `admin resync --tables` repairs the table.
Before repairing, decide which side is right: `admin resync` replaces the target's rows with
DSQL's, NULLs included. When only rows nobody changed since the cut over differ, in the same
columns, DSQL and Aurora started with different data (for example columns the migration left out,
NULL in DSQL): a snapshot would overwrite the target's values with DSQL's NULLs.
`verify_stale`: a table has not been verified for 24 hours (DSQL unreachable, replication always
behind, or the table's re-check inconclusive round after round, see below), or tables still not
verified 24 hours after the first round of continuous verification started (`N tables not
verified yet (verification started 1d 2h ago)`). `run` keeps that start across its restarts and
those of its verify process. While no round has started (verification off, or held back by lag)
the day counts from the first `init`, which `_dfr_meta` keeps (`(first init 1d 6h ago)`). The age
is that of the start, not of the tables: a table added last week waits for the round to reach
it. Until then the verdict can be READY with `replication is current; N of M tables not verified
yet: a rollback refuses them until they match`: `rollback --apply` still refuses those tables
(its `verified` check), so a rollback then needs `rollback --verify` (DSQL must be up) or
`--force`.
`verify_failing`:
comparing a table failed three times in a round while DSQL and the target answered, so the round
went on without it; the error is in the reason and in `run`'s log ("verification of a table
keeps failing"). Run `dfr verify --tables schema.table` for that table to see the whole error;
fix that, then run it again: the reason clears once the table is verified.

Continuous verification does not record a difference at once. About five minutes after the
last difference of the table's pass, and once every shard has applied everything up to then, it
looks at those rows again (up to 10,000 of them). Only rows replication has not touched since are
recorded. A row it has since given a change made before the pass read DSQL was on its way (lag,
or DSQL delivering a change late). Log and status:

- `verification re-checks differences`, with `recheck_at`. Until then `status` shows
  `re-checking <table> (N keys) in 4m` in `Last verified` (`now` once it is under way), and the
  round waits.
- `verification differences cleared on re-check`: all of them were on their way. The table
  counts as verified, unless its extra rows cannot be searched (below).
- `verification found differences` (`verify_mismatch`): the rows that remain, with `rechecked`,
  `cleared`, `changed_again`, `held` and `not_rechecked`.
- `verification inconclusive: replication did not catch up` (`shards_behind`): some shard did not
  get there within another five minutes. Nothing is recorded; the next round checks the table again.
- `verification inconclusive after the re-check`: nothing remains, but some rows cannot be told
  apart from lag: replication changed them again after the read (`changed_again`; a busy row), a
  newer change is held by a UNIQUE conflict (`held`), or there were more differences than were
  kept (`not_rechecked`). Nothing is recorded; the next round checks the table again. A
  conversion error on a row that changes all the time is found once the row is quiet.
- `verification of a table stays inconclusive` (warning): the second round in a row, or later,
  that recorded nothing for the table. Look at the message before it: a shard that stays behind
  (`status --verbose`), holds, or a table that changes so much that verification cannot keep up.

A table with differences can delay the round by up to six minutes, ten when a shard is slow to
get there. `verify --wait-for-replication` and `rollback --verify` do not re-check: while some
shard is behind, or DSQL still has changes to deliver, they can report rows that are on their
way. Run them when nothing has written to DSQL for five minutes and `status --verbose` shows
every open shard `behind 0.0s` ([canary writer](#canary-writer) says what the shard states mean).

A match counts only when it was made after the table's last reload by `admin resync` and after
the last `dfr admin checkpoint reset`: a match from before speaks for rows that have been
replaced since, or for a gap. `status` names such tables (`not verified since their reload`), and
`rollback`'s `verified` check fails them with `dfr verify --tables …` (in a terminal it offers
to verify them now). Continuous verification compares them first in its round, and a table a
resync is reloading waits until its reload is done. A table being reloaded or left half-reloaded
by an interrupted resync is not verified at all ([reloading tables](#reloading-tables-admin-resync)).

A table counts as verified (`Last verified`, the last-known-good that `rollback` relies on) only
after a pass over the whole table in both directions: every DSQL row compared with the target,
and every target key looked up in DSQL (rows only the target has). A pass that does not look
for target-only rows records no match. Missing or different rows it finds are still recorded as
a mismatch. When it finds none it records nothing, so an earlier match or mismatch stays. This
is the case in two situations:

- `verify --skip-extra-rows`. The table's line reads `no missing or different rows · extra not
  checked` instead of `match`, and the verdict ends `extra rows not checked, so no match is
  recorded`. A table with differences shows `extra not checked` where the extra count would
  be. In `--json` the table has `"extra_rows_checked": false` and
  `"last_known_good_recorded": false`. `"extra_rows_not_checked"` stays `null` and `"ok"` stays
  `true` (exit code 0). Use it for a quick look; run `verify` without it to give a table a
  new last verification.
- A table whose target key does not map back to one DSQL key. It can be the key's type: a DSQL
  `text` key stored in a fixed-length `CHAR` column drops trailing blanks. It can be one value:
  a key DSQL cannot have (`1.5` in an integer key, a value that encodes back differently).
  Replication cannot have written such a key, so it is most likely a row only the target has.
  Verify cannot look such a key up in DSQL (the lookup could miss a row DSQL has and call it
  extra), so it stops that table's extra-row search and gives the reason. If it had looked up
  some keys first, it says `extra-row search stopped after N keys: <reason>`. Such a table
  gets no new match, but it is not a mismatch.
  - `status` shows `verify_incomplete` with the reason. `Last verified` adds `N cannot be
    searched for extra rows`. In `status --json`, `verify.extra_rows_not_checked` names up to 20
    such tables and `verify.extra_rows_not_checked_count` counts them all. After 24 hours
    without a match `verify_stale` counts the table too. `run`'s log says it once per table
    ("verification cannot search a table for extra rows").
  - `verify` prints `no missing or different rows, but target rows DSQL lacks cannot be
    searched for: <reason>; no match is recorded` (`; the search stopped after N keys` comes
    before the colon when it had looked some up). Its `--json` has the reason in
    `"extra_rows_not_checked"` and `"ok": false`, and it exits 3 (not verified; 1 when a table
    differs).
  - The `rollback` check `verified` fails and gives the reason. A table that never matched says
    `can never be verified`. One that matched before says `matched DSQL before, but later
    verifications could not search them`: that match says nothing about target-only rows added
    since. Neither says `differed` or `never been verified`, because waiting or verifying again
    changes nothing. A table that also differed says `verify cannot clear that`: a pass that finds
    no difference records nothing, so `verify` cannot clear its mismatch. `rollback
    --verify` says `have no missing or different rows but cannot be searched for target rows
    DSQL lacks`. The orphan check does not let such a table's match cover orphans
    ([orphans](#orphans-in-the-rollback-checks)). The trust report marks it `(extra rows
    unchecked)`.
  - The list is kept in `run`'s memory. After `run` (or its verify process) restarts, it fills
    again as the round reaches each table, which can take one `verify.interval_seconds` plus a
    round. Until then `rollback` says `never been verified` for a table that never matched, and
    it passes `verified` for one that matched before. `verify --tables` or `rollback
    --verify` gives the reason at once. When more tables are listed than the status document
    names, `rollback` fails `verified` and `rollback --verify` names them all.
  - Earlier versions recorded each such pass as a mismatch with no difference in it (`0 missing
    · 0 different · 0 extra`). Such a record is read as what it was, a pass that could not
    search the table, not as a mismatch. `rollback` names the table with `a pass by an earlier
    version could not search it`.

  To clear it, make the key map back and verify again. Change the target column to a type that
  keeps the value (`VARCHAR` instead of `CHAR`) and run `dfr admin mapping refresh`, or remove the
  target rows the reason names. `dfr admin resync --tables schema.table` copies the DSQL rows, but it stops
  before removing rows DSQL lacks, for the same reason. Otherwise look for target-only rows by
  hand: compare the target's keys with DSQL's (for example, an export of both key lists), then
  accept the check with `--force`.

The comparison runs in a child process of `run` (`verify.isolation: process`): it is CPU work in
Python and would otherwise take the interpreter from the shard workers. `ps` shows two
`dsql-fallback-replicator` processes; size the host with one more vCPU than the workers need.
`status --json` shows the child under `verify.process` (`pid`, `alive`, `restarts`). A child that
dies is started again after 60 s ("continuous verification process exited" in the log);
replication is not affected. A child not running after 3 restarts, or for 10 minutes, is
`verify_down` (DEGRADED: tables are not verified again): `dfr logs --errors` says why it stops;
once that is fixed, `dfr stop`, then `dfr start`. Its log events appear in `run`'s log with
`"process": "verify"`.
On a host with a single vCPU, `verify.isolation: thread` keeps it inside `run`.

How long a round takes: it compares one table after another, row by row, so on a large database
it can take longer than the default `verify.interval_seconds`; `dfr status --verbose` shows the
table it is on and how far it has got. The next round starts `interval_seconds` after a round ends.
Plan the first round before you count on `rollback` (it refuses tables that never matched). To
get one table verified sooner, run `dfr verify --tables schema.table` next to `run`.

`verify.enabled: false` turns continuous verification off; `Last verified` then says
`continuous verification off`. Nothing verifies the tables any more: `verify` (or
`rollback --verify` at the rollback) is the only way, and both need DSQL. A day after the first
`init`, or a day after the oldest match, status is DEGRADED with `verify_stale`, and the reason
says `continuous verification is off`. Leave it on unless DSQL cannot take the reads.

#### LWW skip ratio

`lww_anomaly`: more records than usual were skipped as older than the target's row (the share
of records skipped because the target already has a newer change jumped). Expected after a
checkpoint reset or a replay, which the activity log shows (`dfr logs --activity`); otherwise
look for a second replicator on the same stream, or a replayed range.

#### Inactive replication slots

Aurora PostgreSQL only: a replication slot without a consumer (left by the migration's forward
CDC) keeps WAL until the storage fills and the cluster becomes read-only; the replicator's
writes make it fill faster. Once nothing reads the slot:
`SELECT pg_drop_replication_slot('<name>');`

#### Record balance

`record_balance`: a received record has no recorded outcome. This is a replicator bug. Keep the
logs and the output of `dfr status --json`, and report it.

#### Stale status

`status_stale`: `run` holds the lease but has not refreshed its status document for 3 minutes
(or has not written one at all 3 minutes after it started).
Its supervisor jobs are failing or stuck: read the logs. The watchdog stops a stuck `run` after
`concurrency.watchdog_seconds` (5 min).

### (j) Upgrading the replicator

An upgrade is one way once it migrates `_dfr_meta`: the first `dfr start` after it lets init migrate `_dfr_meta`
when the new version needs it, and an older version cannot read it after. `install.sh` says under its verdict
whether this build migrates it (step 2), and `dfr`, `dfr status`, `dfr check` and the start's question say it again
before anything changes. Going back after that is a rebuild with the old version (`dfr admin state reset`, then
`init`); `dfr setup ddl` prints the DDL if a DBA applies it instead. Read the release notes first: the messages of
the commits since the build you run, each with its "Before you upgrade" list when it has one. `dfr --version` names
that build (`(build 1111aaaa2222, 2026-11-01)`); `git -C ~/dfr fetch`, then `git -C ~/dfr log 1111aaaa2222..@{u}`
lists them (`..vX.Y.Z` for a release's tag). With `(build unknown)` (a tarball, an export without `.git`), read them
in the repository's history.

Once the repository has release tags (`git -C ~/dfr tag -l 'v*'`), a release is pinned by its tag: install with
`git clone --branch vX.Y.Z <repository> ~/dfr`, and upgrade with `git -C ~/dfr fetch --tags && git -C ~/dfr checkout
vX.Y.Z`, as the checkout's owner (no sudo). Until then `git -C ~/dfr pull` takes the default branch's newest commit,
which is no release: note the build `install.sh`'s verdict names. A checkout that is not at a tag, where the
repository has tags, is noted under the verdict and installed all the same.

1. Stop replication (it asks first), and let a resync running in the background end: `dfr status` shows it. Do not
   stop one part way: its tables stay half-reloaded until the same resync runs again
   ([reloading tables](#reloading-tables-admin-resync)).

   ```bash
   dfr stop
   ```

2. Get the new version as the checkout's owner, `git -C ~/dfr pull` (or check out a release's tag, above), then
   install it (with a bundle, the new bundle's `install.sh`):

   ```bash
   sudo sh ~/dfr/deploy/install.sh
   ```

   It refuses while the service runs (starting, or restarting after a crash, counts as running) and while a resync
   runs in the background, and installs this version's wheel, unit and `deploy/dfr` as `/usr/local/bin/dfr`. A unit
   whose settings (its lines but comments and blank lines) are this version's, or that the last install left
   unchanged, is replaced silently; any other (edited, or with no record to tell) is kept as
   `/etc/systemd/system/dsql-fallback-replicator.service.dfr-old` and said: put an edit in a drop-in (`sudo
   systemctl edit dsql-fallback-replicator`), which an upgrade never touches. Its verdict names both builds and which
   way it went (`upgraded:`, `downgraded:`, `changed to another build:` or `reinstalled:`), then what this build's
   init does to `_dfr_meta`. A newer schema:

   ```
   $ sudo sh ~/dfr/deploy/install.sh
   installing the replicator and its dependencies (pip)
   upgraded: dsql-fallback-replicator 0.0.9 (build 1111aaaa2222, 2026-11-01)
     → 0.1.0 (build 7f3e2a1c9b04, 2026-12-02)
     ! this build's init, which dfr start runs, migrates a _dfr_meta at schema
       1 to 2, one way: the build before cannot read it after
       (runbook, Upgrading the replicator)

   next: start replication again; it checks, says what it changes on the target
   (_dfr_meta, one way) and asks first (runbook, Upgrading the replicator):
       dfr start
   ```

   With the same schema it says nothing of `_dfr_meta`. A build whose schema is older than the installed build's is
   refused before anything is installed (exit 1):

   ```
   $ sudo sh ~/dfr/deploy/install.sh
   install.sh: this build uses _dfr_meta schema 1, older than the installed
   build's 2: on a target that build started, this one's dfr start refuses;
   nothing was installed: install a build with schema 2 or later, or
   add --allow-older-schema only if the installed build never started on this
   target (runbook, Upgrading the replicator)
   ```

   Type `--allow-older-schema` on the install line only when the installed build never started on this target.
3. Remove a `dfr` alias an earlier version had you define in `~/.bashrc`: an alias wins over the file. Scripts of
   yours that call a command which now asks need `--yes` ([read-only and write
   commands](#read-only-and-write-commands)).
4. Check what the start would meet, without changing anything, then start. When the new version needs `_dfr_meta`
   migrated, init joins the start behind its one question, which says the migration is one way. Items about DSQL,
   Kinesis or the CDC stream can fail while DSQL is down: the start goes on without them.

   ```bash
   dfr check
   dfr start
   ```

   After a rollback (the target is frozen), `dfr start` refuses: run `dfr init` alone, which shows the migration and
   asks, and stop there.
5. Between the preparation day and the cut over, write the admin shell's tools again: while they are older than the
   host's, `dfr` alone prints the tools-only block before the admin-shell step it gives (`next: [admin shell] the
   tools in ~/dfr-setup are older than this host's: write them again:`; its last `if` runs `DFR_TOOLS_ONLY=yes bash
   dfr-prepare.sh`). Run `dfr` alone before any admin-shell step after an upgrade. A block of this version pasted
   while the host still runs an earlier one is refused (`error: unrecognized arguments: --packed`) and saves nothing:
   upgrade the host first.
6. See the verdict:

   ```bash
   dfr status
   ```

---

## Rollback

### (k) Rolling back to Aurora

A rollback cannot be undone: from then on the target belongs to the application. Its checks end in a trust
report, what dfr knows of the target it would hand over: the tables verified and the oldest match, the lag (what a
rollback now could lose), when the application last wrote and the records not applied yet (`--verbose` shows it
whole).

1. Look at the current state:

   ```bash
   dfr status
   dfr rollback --dry-run
   ```
2. Stop the application's writes to DSQL, if DSQL still takes them. Every change committed in
   DSQL after the freeze stays there. The `writes` check reads run's status document (written
   every minute): it fails while an application change was applied within twice
   `evidence.canary_interval_seconds` (20 s by default) before it, or any application row in the
   full minute before it (up to three minutes after the last write), and the trust report shows
   when the last one was applied. The failed item says when it passes if no write arrives
   (`→ passes from about 14:35 UTC if no write arrives`: the first status run writes after both
   bounds); `dfr rollback --wait 5m` checks again every 10 seconds until the writes and the lag
   pass, then asks the same questions, accepting nothing for you. It stops before any question
   when another check fails (`not waiting: ...; nothing changed`, exit 1), and refuses when a
   check gets worse during the wait (`rollback refused: 1 check got worse during the wait`, the
   new finding as `now: …`); at its time it names the check that still fails and asks `force`.
3. Wait until the lag converges and nothing is pending: `dfr status --wait --verbose` ends at
   READY (the canary lag under 5 s, holds, dead letters and incomplete transactions 0, no resync
   running); it does not judge the application's writes (the rollback's writes check does).
   With `--verify`, also wait until nothing has written to DSQL for five minutes and
   `status --verbose` shows every open shard `behind 0.0s`: a canary shows one shard's progress,
   and DSQL can deliver a change minutes late, so `--verify` can otherwise report rows that are
   still on their way. If DSQL is down, the canary cannot be written: `Lag` shows `not measured`
   and `canary_writer` is expected. Wait until `status --verbose` shows every open shard `behind
   0.0s` instead, with `run` running (a shard shown as `open` has no figure yet, one shown as
   `not measured (run down)` has only `run`'s last; [canary writer](#canary-writer)).
4. Apply. In a terminal:

   ```
   $ dfr rollback
   rollback would proceed (checks took 4s)
   trust report: 4 tables verified, the oldest match 14:52 UTC

   plan:
     · first, freeze replication: run stops (exit code 4) and app-fallback
       (us-east-1, account 111122223333) belongs to the application
     · nothing to change in the target's sequences or triggers

   Why do you roll back? (recorded with the rollback): DSQL incident INC-1
   Type rollback to freeze replication and hand app-fallback
   (us-east-1, account 111122223333) to the application,
   or press Enter to stop: rollback
   rollback complete: the target is the application's database now
     ! target  app-fallback.cluster-abc.us-east-1.rds.amazonaws.com: deletion
               protection is on (dfr setup clone); before it takes the load:
               backup retention, readers, monitoring
               (runbook, Rolling back to Aurora)

   next: keep the replicator off at boot, make the target production-ready (the
   target item above), then point the application at it:
       dfr stop --disable

   More: dfr rollback --verbose
   ```

   When tables are not verified since their reload, or have never matched, it first offers
   `Type verify to verify <tables> now, or press Enter to go on without it:` (DSQL must be up),
   and checks again after the verification; one that cannot run (DSQL down) says `could not
   verify: ...; the checks above stand` and goes on (one that fails a minute or more after the
   checks says how old they are, and they run again first). While the checks run, a line in the
   terminal says what they do (the orphan scan names how many foreign keys it reads); it is
   erased before the result. When checks fail that `--force` accepts, it asks
   `Type force to roll back although 1 check fails (it is recorded with the rollback), or press
   Enter to stop:`. The last question and the plan's first line name the target as the
   configuration gives it: its cluster (or instance) id and Region from `target.host`, and its
   account from the Kinesis stream's ARN (`app-fallback (us-east-1, account 111122223333)`), so
   that a staging and a production terminal never look the same.

   `dfr rollback --apply --reason "…"` in a terminal shows the same checks, trust report and plan,
   then asks only for the word `rollback` (`--force` answers `force`, `--reason` the reason); a
   check that fails without `--force` refuses it there, its `Or,` line the command to type
   (`--apply --force --reason "…"`, which asks again). With `--force` and a check
   failing, the question says what it accepts: `Type rollback to freeze replication and hand
   app-fallback (us-east-1, account 111122223333) to the application although 1 check fails
   (accepted with --force, recorded with the rollback), or press Enter to stop:`. Typed in a
   terminal with its output piped (to `tee`, say), or with `--json`, it is refused before the
   checks, exit 2 and nothing changed (`rollback refused: stdout is not a terminal (a pipe?), and
   --apply asks before it freezes replication; nothing changed`; with `--json`, `rollback
   refused: --json cannot ask, …`): run it without the pipe or `--json` to be asked, or with
   `--yes` for a script. A script applies with the flags and `--yes`, and is asked nothing
   (this line is a script's; in a terminal, type `dfr rollback` and answer it):

   ```bash
   dfr rollback --apply --yes --reason "DSQL incident <ticket>"
   ```

   Without a terminal `--apply` rolls back at once, with `--yes` or without, as before. Its
   refusal's `Or,` line and the fix for a missing `--reason` are then the script's form, with
   `--yes` and marked `confirmed` (`--json`: `"confirmed": true`), such as `--apply --yes
   --force --reason "…"`: it rolls back without a question. `--yes` is refused without
   `--apply` or `--verify` (`--yes applies to rollback --apply and --verify only`, with `leave it
   out: it answers the question of --apply or --verify`): `dfr rollback` alone in a terminal asks
   each question itself.

   It refuses while a check fails (lag of the canary or of any shard, application writes still
   arriving, holds, dead letters, incomplete transactions, a resync running or left unfinished,
   tables or columns not replicated, orphans, global settings (`settings`), tables never
   verified, differing at their last verification or not verified since their reload, the
   checkpoint reset or a dead-letter purge ([(h) dead letters](#h-dead-letters), step 5),
   sequences, triggers). Fix them, or accept them with `--force` (`force` in a terminal);
   accepted checks are recorded with the rollback (orphans:
   [orphans in the rollback checks](#orphans-in-the-rollback-checks)). The target's identity is
   checked first ([why run does not start](#why-run-does-not-start)): a target that is not the
   cluster the first init recorded refuses even with `--force` (exit 2, `rollback refused:
   target.host is not the cluster the first init recorded`, with `next: point target.host at
   the clone, then roll back again`; on a database dfr did not make, `at <db>'s writer
   endpoint`), and a target whose identity is unknown (`target_unsure`: the server cannot tell,
   for example after a failover) refuses until `--force` (or `force` typed in a terminal), with
   `dfr config target.host` to check where `target.host` points.

   Right before the freeze it checks the lag, the writes, holds, dead letters, transactions and
   the resync again (the orphan scan and `--verify` can take long, and so can the time at a
   terminal's questions: `dfr rollback` reads them again after its last answer, `rollback --apply`
   right before it freezes). `--force` accepts what the checks found, not the check's name:
   anything worse refuses even with `--force`. That is a check that passed and now fails, run
   having stopped since you accepted a lag (for example one you could not measure while DSQL was
   down), application changes arriving where the first look saw none or could not see, more
   holds, dead letters or incomplete transactions than you accepted, a dead-letter purge since
   the first look (the count of dead letters went down, which alone would read as better), or a
   resync started since the checks. For the resync, `--force` accepts only the one the checks found running, whether it
   still runs or has ended since; a resync started since the checks, the interrupted one taken
   over (it keeps its run id) or found running again refuses (exit 1, nothing changed):

   ```
   rollback refused: 1 check got worse during the checks; nothing changed
     ✗ resync  now: a resync started since the checks: by bob at 10:06 UTC,
               reloading app.orders; a rollback now freezes a
               half-reloaded table
               → wait for it to end:
       dfr status --wait --timeout 24h

   trust report: 4 tables verified, the oldest match 07:36 UTC

   next: check again, and decide on what it finds now:
       dfr rollback

   More: dfr rollback --verbose (7 checks passed)
   ```

   One that has ended since says `now: a resync started since the checks: by bob at 10:06 UTC, on
   app.orders, and ended at 10:09 UTC; the checks are from before its reload`: check again. With
   `--json` the document is as before, with that check item (label `resync`, its `detail`
   starting `now: `). A lag
   that grew, or that is measured now where the canary could not be written before, stays accepted
   while run is alive: the trust report shows the lag right before the freeze. After a refusal,
   run `dfr rollback` again and decide on what it shows then (`--force` alone would accept what
   that first look finds). The refusal shows the first look's failures as accepted, and the
   new finding as `now: ...` below each. A refusal without `--force` ends with
   `dfr rollback --dry-run` to check again, then `Or,` the `--apply --force` to accept them on
   purpose (`Or, accept all 3 on purpose:`; in a terminal it shows the checks again and asks for
   the word `rollback`; its `--reason` must say why: the placeholder `<why you roll back>` is
   refused). Then,
   in this order:
   - it freezes replication: `run` stops with exit code 4 and systemd does not restart it, and
     it records the final holds, dead letters and incomplete transactions (they no longer change).
     The trust report shows these final counts (`not applied`), and its `at risk` line (the RPO)
     is the lag measured right before the freeze ("not measured" if run had stopped). Any that
     appeared since that last look are warned about, accepted with `--force` or not;
   - it advances sequences / AUTO_INCREMENT past the replicated keys;
   - it re-creates the MySQL triggers init saved and dropped: on a clone as the rollback account
     (the DEFINER changes, see [database accounts](#database-accounts)); on a database dfr did not
     make (`target.existing`) each as its own definer, printing for its owner the ones it cannot
     create. The checks warn when a trigger's definer is another account. With
     `rollback.restore_triggers: false` it prints their statements instead, for a DBA to create as
     their definer before the application writes;
   - it records every action, the reason and who ran it in `_dfr_meta.cutback_log`.

   If a step after the freeze fails (`rollback not finished: 1 step failed; replication stays
   frozen`), fix the cause and run the command its `next:` gives, `dfr rollback`, again: on a
   frozen target with steps left it shows what is left and asks `Type rollback to finish the
   rollback of app-fallback (us-east-1, account 111122223333)`; the target stays frozen and
   completed steps are skipped. A script gives the same
   flags as before. Applying again after a finished rollback says `rollback already complete at
   <time>: nothing changed`.
5. Once `dfr status` shows `FROZEN  rollback completed at <time>`, the done screen's `next:`
   in its order. If it shows `rollback not finished; frozen at <time>` instead (reason
   `cutback_unfinished`), a step after the freeze failed: sequences or triggers may not be ready,
   so the application's first writes could collide on keys. Go back to step 4 and run
   `dfr rollback` again (`dfr` alone prints it too).

   First `dfr stop --disable`, so that a reboot does not start `run` again. Then make the target
   ready for production before it takes the load: a clone `dfr setup clone` made already has
   deletion protection on, but its backup retention, readers (Aurora replicas) and monitoring are
   yours to set as for the original; on a database dfr did not make, dfr changed none of its
   settings: check them with its owner (the done screen's `target` item says which). Then point
   the application at the target's writer endpoint. systemd shows the unit `inactive (dead)` with
   `code=exited, status=4` (it may print `status=4/NOPERMISSION`): exit code 4 is a clean stop for
   the unit, not a failure.

   The done screen is the verdict, then what the application's database still needs before it
   writes (the target; triggers re-created, said in the past; records that appeared at the freeze
   or were accepted, with `dfr status --verbose`, `dfr admin dlq` and `dfr admin transactions` to
   review them), then the other checks accepted with `--force` under
   `accepted with --force (recorded with the rollback):`, without their actions (they were ways
   to make them pass and no longer apply), then what the checks noted that needs nothing
   (`noted, nothing to do:`), and `next:`. `dfr rollback --verbose` adds the steps done (`done:`,
   with the counts at the freeze), what is recorded with the rollback (`recorded with the
   rollback:`, who froze it and why) and the trust report's facts (`trust report:`). `dfr
   rollback --json` keeps every check as it was found, and its `verdict` is the first look's;
   its `items` mark each accepted check `(accepted with --force)`; `_dfr_meta.cutback_log` keeps
   it too.

What a rollback can lose: changes committed in DSQL within the lag (RPO = the canary lag), those
committed after the freeze, and the rest of transactions that were in flight. The rollback trust
report lists open and incomplete transactions, when the last application change was applied,
per-table verification (a table reloaded after its match is named as such), and tables whose
baseline was not verified.

Keep `_dfr_meta` after a rollback: its freeze stops anyone from starting `run` against a target
the application now writes to. A frozen target is a mode, and every command treats it as one:

- `status` shows the freeze as its only reason (after `cutback_unfinished`, while an apply has
  not finished): who froze it and why, and the holds, dead letters and incomplete transactions
  left at the freeze (`status --verbose` lists them; review them by hand). Run being down, the
  lag and rows applied of run's last document, the time to data loss ("n/a") and the dry-run
  reminder are not shown: run, `admin resync`, `verify` and the
  replays refuse a frozen target, and `rollback --dry-run` shows what is left and records
  nothing. `admin dlq` and `admin mapping refresh` do not suggest a replay or a snapshot either.
- `dfr rollback` on a frozen target says who rolled back, when and why (`rollback completed at
  <time> by <user> (reason: …); replication is frozen`), that there is nothing to do now, where to
  read about replicating into it again, and `dfr teardown` for when the fallback is no longer
  needed (after `dfr stop --disable` while the unit still starts at boot). An unfinished one
  counts the steps left (`rollback not finished: replication is frozen; 1 step is left`), the
  record of the finish last.
- `init` (for example after an upgrade, [j](#j-upgrading-the-replicator)) migrates `_dfr_meta`
  and leaves the MySQL triggers of replicated tables in place: they are the application's now. It
  warns about saved triggers that are not on the target (the application writes without them:
  run `dfr rollback`) and ends with "the target belongs to the application now", with no `next:`.
- `dfr shell target` says the target is the application's database now and that nothing
  overwrites a write; `dfr shell dsql` says a write there stays in DSQL.
- `admin state drop` prints what goes with the freeze record and needs `--drop-freeze` before it
  asks ([m](#m-taking-the-fallback-down)). Do not unfreeze to drop: an unfrozen target with its
  checkpoints and passed init replicates again on the next `dfr start`.
- `dfr start` refuses (exit 4), and `dfr` alone says `dfr stop --disable` while the unit is still
  enabled at boot, then `dfr teardown` once the fallback is no longer needed.

#### Orphans in the rollback checks

The target's foreign keys are not enforced while replicating, and DSQL enforces none, so
`rollback` scans every foreign key of the replicated tables for child rows without a parent. For
each sample it asks DSQL:

- `orphan in DSQL too`: DSQL has the same child without a parent. It is not a replication error;
  the application wrote it. When every orphan was checked this way the check only warns (`!`).
  When there are more orphans than samples (20 per key, the lowest keys), the rest were not
  looked up, and the last verifications of both the child and the parent table have to speak
  for them. The check still only warns when every sample is an orphan in DSQL too and each of
  the two tables matched DSQL at its last verification (`Last verified`, not `differs`), at or
  after `baseline.cutover_at` if it is set, within the last 9 days (watermark cleanup can hide
  older changes), with nothing in it changed since (`Changed since` 0). The child rows were then
  the ones DSQL had at that verification, and DSQL had no parent the target lacks; replication
  has applied no change to either table since. Only a pass that also looked for target rows
  DSQL lacks counts as a match ([verification](#verification)). `verify --skip-extra-rows`
  records none, so it neither gives a table a new last verification nor covers orphans here.
  A table verify cannot search for target rows DSQL lacks (its key does not map back) does not
  cover either, even with an earlier match (`cannot be searched for target rows DSQL lacks`):
  check those orphans by hand and accept them with `--force`.
  Otherwise the check fails (`✗`) and names the condition that is missing. Once nothing writes
  to DSQL and the lag is 0, `verify --tables <child>,<parent>` (DSQL tables, without
  `--skip-extra-rows`) gives both tables a new last verification; run `rollback` again (`rollback
  --verify` compares after the orphan scan, so its result counts on the next run). If you are
  confident without it, accept the check with `--force`; the acceptance is recorded.
- `parent exists in DSQL`: the target is missing the parent. Wait until the lag is 0 and run
  `rollback` again; if it stays, verify the parent table (`verify --tables`) and repair it
  (`admin resync --tables`).
- `row not in DSQL`: the child itself is gone in DSQL; its delete has not been applied yet.

### Returning to DSQL after a rollback

Replicating again into a target the application has written to would apply DSQL changes over
the application's writes: those writes leave no watermark, so last-writer-wins cannot tell. A
frozen target therefore stays frozen (`run`, `init` and `status` say so, with nothing to start)
until you return to DSQL on purpose, as part of a new migration: stop the application's writes
to Aurora and move it back to DSQL first. Then, in this order, the one recipe every command
prints:

1. While the target is frozen, forget the old replication state, then lift the freeze. Each
   previews and asks for `yes`, so run them one at a time (pasted together into a shell without
   bracketed paste, the second line would be the first's answer); `unfreeze` asks for the reason
   too and records it with who ran it:

   ```bash
   dfr admin state reset
   ```

   then:

   ```bash
   dfr admin state unfreeze
   ```

   `unfreeze` names the target in its preview and its question, as the rollback does
   (`admin state unfreeze would lift the freeze on app-fallback (us-east-1, account
   111122223333): replication could start again`, then `Type yes to lift the freeze on …`). It
   warns first (`WARNING: the freeze protects the application's writes.`), then ends
   with the rest of the recipe, the time of the unfreeze filled in. Each of its commands asks, so
   each is a block of its own, the next under `then:` with what it does (a command that asks is
   the last line of its block):

   ```
   unfrozen: replication may resume only after a resync from DSQL

   next: rebuild the target from DSQL, in this order
   (runbook, Returning to DSQL after a rollback):
     -- copy from here: 2 lines -----------------------------------------------
       dfr config set baseline.mode=snapshot baseline.start=at-timestamp \
         baseline.cutover_at=2026-12-05T10:00:00Z
     -- to here ---------------------------------------------------------------
   then: check and prepare the target:
       dfr init
   then: start replication:
       dfr start
   then: load every table from DSQL:
       dfr admin resync --all
   then: compare with DSQL:
       dfr verify
   ```

2. Run those commands as printed, one block at a time; each shows what it changes and asks
   (`dfr init` asks whether the migration back to DSQL has finished): `run` reads DSQL from the
   unfreeze, starts, and the resync loads every table from DSQL while it runs ([reloading
   tables](#reloading-tables-admin-resync)).
   Until an init in snapshot mode has passed after the unfreeze, `run` refuses to start
   (`return_to_dsql`, [why run does not start](#why-run-does-not-start)), with these commands.
   After it, `status` is BROKEN with `resync_required` until a `--all` resync has finished with
   nothing held and no dead letter left; tables a resync left unfinished before are reloaded from
   the start. After `dfr admin state drop` of this target (the replication state dropped, not
   reset), `dfr start` does not prepare it again by itself: it refuses (exit 2) and prints these
   same commands, with the drop's time in `baseline.cutover_at`; `dfr` alone prints the first of
   them.
3. Verify, then wait for READY ([reading status](#reading-status)) before you count on the
   fallback again.

### (l) Rollback dry run

A rollback procedure that has never been practised cannot be trusted. `status` adds the note
`dry_run_overdue` (`no rollback dry run for 30 days`, with `dfr rollback --dry-run`) when the last
dry run is older than `rollback.dry_run_reminder_days` (30), counting from the first init if
there has never been one.

1. Run the dry run. It performs every check of a real rollback, makes the trust report and the
   sequence and trigger plan, measures the time, and records one audit row in
   `_dfr_meta.cutback_log` (kind `dry_run`), whatever its verdict: that row clears the reminder.
   It changes neither data nor replication state (no freeze, sequence, trigger, lease or
   checkpoint), and asks nothing, in a terminal or not:

   ```bash
   dfr rollback --dry-run
   ```

   ```
   $ dfr rollback --dry-run
   dry run recorded: rollback would proceed (checks took 4s);
   nothing changed on the target
     ! writes  the application changed DSQL 16s ago: a rollback now would leave
               those changes in DSQL (--apply refuses while they arrive)
               → passes from about 14:56 UTC if no write arrives
               → before a real rollback, stop the application's writes to DSQL
                 (getting started, Rolling back to Aurora) and check again once
                 it passes, or accept them with --force (changes committed in
                 DSQL after the freeze stay there):
       dfr rollback

   trust report: 4 tables verified, the oldest match 14:52 UTC

   plan:
     · first, freeze replication: run stops (exit code 4) and app-fallback
       (us-east-1, account 111122223333) belongs to the application
     · advance AUTO_INCREMENT of app.orders.id: next 48,001 → 49,211 (max
       48,211 + margin 1,000)
     · restore trigger app.trg_audit on app.orders (DEFINER `admin`@`%` becomes
       the rollback account)

   next: nothing to do now; on the day of a real rollback, stop the
   application's writes to DSQL first, then roll back in a terminal, which asks
   before each step (getting started, The real rollback)
   More: dfr rollback --dry-run --verbose (7 checks passed)
   ```

   Its first line is `dry run recorded: rollback would proceed` (exit 0) or `dry run recorded:
   rollback would refuse` (exit 1, what would block a rollback right now). A dry run runs while
   the application writes to DSQL, so the `writes` check is a look (`!`) there, and the dry run
   still passes; with `--json` the item carries `"on_apply": "fail"`. A real rollback stops the
   writes first ((k), step 2): `rollback --apply` and the terminal's rollback refuse on the same
   writes. A dry run that would refuse ends with `next: fix the items above, then rehearse
   again` and `dfr rollback --dry-run`, then an `Or,` line: on the day of a real rollback,
   accept them on purpose (in a terminal the rollback asks first); that next is the screen's
   only (`--json` keeps `next` empty). `dfr rollback` without a terminal, and `dfr rollback
   --json`, are the same dry run and record their row too. A dry run given `--set` says so in
   its verdict, `…; nothing changed on the target; rehearsed with --set KEY=VALUE (this command
   only; a rollback runs without it)`, and its row and `--json` gain the optional `overrides`
   (the values, a secret's redacted): a copy of the screen or the row read later shows the
   verdict was reached with them. Under a pipe (`dfr rollback | tee
   rollback.txt`: a terminal on standard input, not on standard output) a dry run that would
   proceed ends with a `next:` that says why it did not ask, `stdout is not a terminal (a pipe?);
   on the day of a real rollback, stop the application's writes to DSQL first, then run it
   without the pipe, which asks before each step (getting started, The real rollback)`, with
   `dfr rollback` under it; one that would refuse keeps `fix the items above, then rehearse
   again`, and its `Or,` line says `accept them on purpose: without the pipe (stdout is not a
   terminal here), the rollback asks before it accepts them`. A target.host that is not the
   cluster the first init recorded names no pipe: `point target.host at the clone, then rehearse
   again` (`at <db>'s writer endpoint` on a database dfr did not make) comes first. On a frozen
   target it shows what is left and records nothing.
2. Read the result with the team: what would block a rollback today, the trust report, the plan
   (`dfr rollback --dry-run --verbose` shows every check).
3. Practice steps 2 to 5 of (k) on a staging copy if you have one, including pointing the
   application at Aurora.
4. Keep the dry run's output (`dfr rollback --dry-run --json`) with your operations records. For
   monitoring, read `dfr status --json` (its `dry_run` block has `last_at`, `days_ago` and
   `never`), not the dry run: each dry run adds a row.

---

## Decommissioning

### (m) Taking the fallback down

When DSQL is stable and the fallback is no longer needed, take it down in two parts, one per
machine, each with its own typed word (the same steps as the getting started guide, Taking the
fallback down). The host part comes first: it saves the final reports while `run` is up, and
drops the replicator's state while the host can still reach the target and DSQL. The AWS part then
deletes what the host needed for that.

1. [host] The host part:

   ```bash
   dfr teardown
   ```

   It previews both parts, the AWS part with the Region and account it deletes in, and asks for
   `teardown` (`--yes` asks nothing, for a script; without a terminal it only previews and exits
   2):

   ```
   teardown would take the fallback down
     on this host now:  save the final status and trust report, stop and
                        disable run, drop _dfr_meta (with the freeze record)
                        and the DSQL canary
     in AWS, after:     the CDC and Kinesis streams, the CDC role, the host's
                        policies, the clone's security group and parameter
                        group (ap-northeast-2, account 111122223333)
     stays:             the clone app-fallback (the application's database
                        since the rollback at 2026-12-03 10:04 UTC), the
                        original app, the DSQL cluster, this host

   Type teardown to take the host part down now: teardown
   ```

   Without a rollback the clone is only the replicator's copy: before the word `teardown` it asks
   `Type delete to delete the clone too (a final snapshot is kept), or press Enter to keep it:`
   (`--delete-clone` answers it; refused after a rollback, when the clone is the application's
   database). When saved trigger definitions were never restored, its parenthesis adds
   `; N unrestored trigger definitions are dropped first, with _dfr_meta` (by the host part, before
   the AWS part's final snapshot, which so has none of them). Without `target.clone_of` it does
   not ask, and refuses `--delete-clone`: the AWS part could not check the clone's tag against the
   original, so it would keep the clone anyway. A rollback in progress refuses it before its
   question, and so does another teardown (exit 1, nothing changed:
   `teardown refused: dfr rollback by alice is in progress`, with why and `dfr teardown` to run
   once it ended); from then on the teardown is in progress itself, held by a child that runs as
   dfr and commits each step's phase ([commands in progress](#commands-in-progress)). The preview
   takes no lock.
   Then, in this order, each step on its line (on a terminal a live line says the one that runs,
   and a step that took 10 s or more says how long):
   - it saves `dfr status --json` and `dfr rollback --json` (the dry run, which records its row
     while `_dfr_meta` is still there) as `final-status.json` and `final-trust-report.json` in
     `/var/lib/dsql-fallback-replicator`, while `run` is up; their exit codes are recorded, never a
     stop;
   - it stops and disables `run` (`systemctl disable --now`, as `dfr stop --disable`);
   - it drops the replicator's state as the service user, as `dfr admin state drop` does
     (`--drop-freeze` on a frozen target): `_dfr_meta` on the target, with the freeze record, and
     the DSQL canary init made (`<canary_schema>._dfr_canary`, and the schema when nothing else is
     in it and it is not `public`; `source.canary_schema`, default `dfr`); the drop leaves its
     record, `state-dropped.json`, next to the teardown's, so that `dfr start` does not prepare
     the target again by itself;
   - last, it writes `/var/lib/dsql-fallback-replicator/teardown.json` (root:dfr 0640: the service
     user reads it, and a record not owned by root, one its group or others can write, or a
     symlink is refused): what the AWS part needs once `_dfr_meta` is gone (the CDC stream, the
     Kinesis stream, the Region, the host's instance and role, the clone and the original, whether
     a rollback was made and whether to delete the clone). It checks that record before its first
     change: a configuration the record could not hold is refused with nothing changed. A record
     older than the configuration's last `config.d/50-clone.yaml` (a setup clone since) is an
     earlier fallback's, and nothing uses it.

   A drop of `_dfr_meta` it cannot make stops it there (`✗ _dfr_meta not dropped: ...`, then
   `host part stopped at the drop`), with what to do, and writes no record; run `dfr teardown`
   again once it is fixed:
   - saved trigger definitions that were never restored, when the clone stays (kept, or after a
     rollback): `dfr admin state drop --force` drops them for good (it asks first; after a rollback
     with `--drop-freeze`, if no one needs them, as a DBA may still create them on the clone). A
     teardown that deletes the clone drops them with `_dfr_meta`, as it says before the typed word
     (its question, or with `--delete-clone` its preview's `on this host now:` row), and stops here
     too when another number is pending by then;
   - the drop itself failing (the target does not answer): fix the cause.

   What the DSQL canary's drop could not do does not stop it: the step says it with `!`, the
   verdict says it too, and the host part finishes:
   - the canary another replicator on the DSQL cluster still writes (the same
     `source.canary_schema`) is kept. Drop it with the last replicator on the cluster
     (`dfr admin state drop --drop-shared-canary` drops it anyway once `_dfr_meta` is gone);
   - with a `source.database_role` other than `admin` (a dedicated DSQL role), the canary is left
     to the DSQL admin role: the step prints the statements to run as admin in DSQL, each on its
     own;
   - a DSQL cluster already deleted: the canary went with it (`✓`);
   - DSQL out of reach, or a canary statement that failed: `_dfr_meta` is dropped, the canary is
     not; `next:` is `dfr teardown` again, to run once DSQL answers (it drops only what is left,
     and the record keeps it) and before the AWS part deletes this host's policies, then the AWS
     part. Until then `dfr` alone gives that `dfr teardown`, not the AWS part. The AWS part names
     the canary before it asks while the host's policies are there; run anyway, or again once
     they are gone (deleted by it, a run before it or by hand), it lists the canary as left
     (`teardown stopped short; 1 item needs you`, exit 1), with the statements for the DSQL admin
     role. The first, `SELECT written_at FROM <canary_schema>._dfr_canary`, is to run twice,
     `evidence.canary_interval_seconds` plus 5 seconds apart, as the host part's drop watches:
     a `written_at` that changed is another replicator's on the DSQL cluster (they share the
     canary, see "Known limitations"), and the canary stays then, as the host part keeps it.

   It ends with the AWS part's command for the admin shell:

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

   A second `dfr teardown` prints the admin shell's part again (first checking a canary the first
   run could not); to set a fallback up again on this host, follow the guide's "Taking the fallback
   down", 4 (configure again only after the AWS part). Do not `dfr admin state unfreeze` before a
   new `setup`: an unfrozen target with its checkpoints and a passed init would replicate again on
   the next start.

   Before the clone (`target.clone_of` set and no `config.d/50-clone.yaml`: the preparation is
   done, the clone's script never ran, for example a cut over called off) there is no target and
   no `_dfr_meta`, and the host part runs no child: no facts read, no final reports, no drop. It
   disables `run` when its unit is installed (`systemctl disable --now`), writes the record with
   `delete_clone` false and no final reports (the clone it names is the one the configuration
   plans), and refuses `--delete-clone` (`no clone yet: there is no clone to delete`). Its preview
   says `no clone was made: teardown undoes the preparation`, and it ends with:

   ```
   host part done: run is off (no clone was made: nothing else to do here)

   next: [admin shell] take the AWS part down; it shows what it deletes, then
   asks (getting started, Taking the fallback down):
       cd ~/dfr-setup && ./dfr-run teardown

   More: on this host, dfr setup tools (the block that writes ~/dfr-setup on a
         new admin shell: another PC or person, or CloudShell in
         another Region)
   ```
2. [admin shell] The AWS part, from the host part's record (`dfr setup teardown` refuses with
   `dfr teardown` while there is none):

   ```bash
   cd ~/dfr-setup && ./dfr-run teardown
   ```

   `./dfr-run` gets the script and shows its values but asks nothing itself: the script first
   lists what it would delete and what is not there, read only, and asks for `teardown` in a
   terminal (a script gives `--yes`, which passes `TEARDOWN=yes`). Without a terminal and without
   it, it deletes nothing and exits 2 (`nothing was deleted: without a terminal it asks nothing;
   to delete them:`, then the run line with `TEARDOWN=yes`).
   A record of another configuration (another Kinesis stream, Region, clone or original) is
   refused. Then it deletes, waiting for each and skipping what is not there:

   | Deleted, in this order | Kept when |
   |---|---|
   | the CDC streams into the Kinesis stream (the one the host recorded too) | DSQL says it delivers into another Kinesis stream: another deployment's, said so |
   | the setup stack of the CloudFormation form, `dfr-setup-<h8>` (or an earlier version's `dfr-setup` that made this stream) | - |
   | the Kinesis stream (a stack keeps it) | - |
   | the CDC role and its policy | an earlier version's `dfr-dsql-cdc`, which other deployments may share, without `DELETE_LEGACY_ROLE=yes`; a role with something attached that dfr did not put there |
   | the host's policies: `dsql-fallback-replicator-<h8>` and its target policy (and an earlier version's `dsql-fallback-replicator` when it names this stream) | - |
   | the clone, when the host part was told to delete it: deletion protection off, its instances, then the cluster with a final snapshot `<clone>-dfr-final-<yyyymmdd>` (named at the end) | the configuration does not name its original (`target.clone_of`), or the clone lacks the tag `dfr:fallback-of=<original>` that `dfr setup clone` puts on it (listed under what stays, with the reason) |
   | the clone's security group `dfr-fallback-db-<clone>` and, for MySQL, the parameter group `dfr-<h8>` | a database still uses it (said so) |

   `DELETE_LEGACY_ROLE=yes` goes on the run line
   (`cd ~/dfr-setup && DELETE_LEGACY_ROLE=yes ./dfr-run teardown`). In a terminal a wait keeps one
   line that changes every second (`◌ <what>: deleting, 4m 10s`; Ctrl-C stops the wait too, but AWS
   goes on deleting: the verdict says so, and to run it again once AWS has deleted it). A clone you
   kept that stays with its deletion protection on gets the command that turns it off, for the day
   you delete it: only one tagged `dfr:fallback-of=<original>`, and never after a rollback (the
   clone is then the application's database). A role with something attached that dfr did not put
   there is kept and listed at the end with the commands that show what is attached and the one
   that deletes the role (`teardown stopped short; 1 item needs you:`, exit 1). With nothing left
   to delete it says what is not there, then
   `teardown done: nothing of this deployment is left to delete; stays (not touched): …` (with a
   DSQL canary the host part did not drop, its item instead, as in step 1). On RDS it names the
   clone the restored instance, as the clone script does. It never touches the original, and ends
   with `teardown done: <n> deleted, <n> not there[, <n> kept (above)]; stays (not touched): …`,
   the plan's list (the clone you kept, the original, the DSQL cluster, the host, `~/dfr-setup`),
   with the guide's part that says what to do with each. A failure names the step
   (`✗ <what> was not deleted:`, with AWS's answer folded under it once), then `next:` with the run
   line, and the verdict `teardown not done: stopped at <what>`: run it again, it skips what is
   gone. The Kinesis stream is deleted without `--enforce-consumer-deletion`: a consumer registered
   on it (enhanced fan-out, another reader's) makes AWS refuse, and the script stops there, with
   nothing after it deleted:

   ```
     ✗ the Kinesis stream dfr-cdc was not deleted:
       An error occurred (ResourceInUseException) when calling the DeleteStream
       operation: Stream dfr-cdc has registered consumers

   next: fix the error above, then run it again (it skips what is gone):
       cd ~/dfr-setup && ./dfr-run teardown

   teardown not done: stopped at the Kinesis stream dfr-cdc
   ```

   Deregister the consumer (`aws kinesis list-stream-consumers --stream-arn <arn>` names it), then
   run it again: the script has no way to keep the stream and go on, so every run stops at it
   until the consumer is gone.

   From the record of a teardown before the clone (its first line: `the preparation for <cluster>
   in <region> (no clone was made)`) it deletes what the preparation made (the CDC
   streams into the Kinesis stream, the Kinesis stream, the CDC role, the host's policy and, for
   MySQL, the parameter group `dfr-<h8>`), lists the clone and its security group under
   `not there:`, and names no clone among what stays (`stays (not touched): the original
   <original>, …`).

   **It keeps what is newer than its record.** The script holds the host part's end (`DONE_AT`,
   UTC, a fixed value of the record, by the host's clock, which must not run ahead of AWS's, or a
   resource made in that window could pass as older: chrony keeps it to seconds) and reads when the
   Kinesis stream, the CDC streams into it and the clone were made: one made after it, or whose
   time it cannot read, stops every delete before the question, `TEARDOWN=yes` too, with nothing
   deleted (`teardown not done: another preparation uses these names`, exit 1). To take that later
   deployment down, run its own host part first, then a fresh
   `cd ~/dfr-setup && ./dfr-run teardown`, never an older copy with `--local`. Only those three
   carry a time, so a later preparation that reused everything (its AWS part never ran) cannot be
   told apart: configure again only once the AWS part is done.
3. [admin shell] What is yours to delete, when you no longer need it: the topic of `run`'s
   notices (`observability.sns_topic_arn`) if you made one for this fallback
   (`aws sns delete-topic --topic-arn "<sns-topic-arn>" --region "<region>"`), `~/dfr-setup` in
   the admin shell (the scripts, their logs and policy files), and the deleted clone's final
   snapshot `<clone>-dfr-final-<yyyymmdd>` (charged for storage; the guide's "Taking the fallback
   down" gives the commands).
4. Database roles and accounts, only if you made them (`dfr setup sql`): in DSQL as admin, the
   dedicated `source.database_role` (revoke what `dfr setup sql` granted it, then `DROP ROLE`;
   nothing to drop when it is `admin`); on the target, `dfr_run` and `dfr_admin` (on the clone
   you keep and on the original).
5. [host] Removing dfr from the host, or terminate the host. Only once `dfr` alone says `taken
   down: both parts are done`: before it, the record in `/var/lib/dsql-fallback-replicator` is
   what says what is left. Keep a copy of the final reports first if you need them (`teardown.json`
   and the final status and trust report are in `/var/lib/dsql-fallback-replicator`, the activity
   log in `/var/log/dsql-fallback-replicator`); the environment file holds the passwords. dfr has
   no uninstall command (below):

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

   `/etc/sudoers.d/dfr-operators` too, if you wrote one ([access and sudo](#access-and-sudo)).
   `install.sh` installed python3.11 and the SQL clients only where they were missing: remove them
   (`sudo dnf remove python3.11`, and `postgresql17`, `postgresql16` or `mariadb1011`) only if
   nothing else on the host uses them. Deferred: an uninstall command (other22 of the 2026-12-09
   CLI benchmark), which would delete the program that runs it and the record that says the
   teardown is done; the commands above, typed by a person, keep that decision theirs.
6. [admin shell] The clone, unless you had it deleted in step 1, and the original cluster are
   yours to decide on: this tool deletes neither. The clone `dfr setup clone` made has deletion
   protection on: turn it off before you delete it.

**With an existing database** (`target.existing`, [using an existing
database](#using-an-existing-database)) the same two parts take the replicator off it, and never
delete, stop or change the database:
- The host part's preview says `teardown would take the replicator off <id>`, and the done screen
  says what stays (`the database <id> and its data, the DSQL cluster, this host, the
  accounts made for dfr on <id>`). `--delete-clone` is refused, on every run (`teardown does not
  delete <id>: it is target.existing`): there is no clone to delete.
- On MySQL it first creates the saved triggers again as their definers, in their saved firing
  order (`✓ 3 saved triggers created again as their definers (…)`), each waiting at most
  10 seconds for its table. One it could not create so is written to `pending-triggers-<config>.sql` in the
  state directory (mode 0600), and `_dfr_meta` stays: `_dfr_meta not dropped: 1 saved trigger
  could not be created as its definer`. The database's owner creates it as that account from the
  file, then `dfr teardown` again finds it there and goes on. On PostgreSQL the drop of
  `_dfr_meta` and what is in it waits at most 10 seconds for its lock and is never run while an
  object outside `_dfr_meta` depends on it (a view, a foreign key): the teardown stops and names
  them. A `_dfr_meta` of another dfr deployment (`other_setup_existing`) is never dropped.
- The accounts made for dfr on the database stay (they may serve other uses): the done screen
  prints their statements for the database's owner (`DROP USER` on MySQL; on PostgreSQL the
  `REVOKE` of what `dfr setup sql` granted, then `DROP USER`), not run. The master user is never
  among them. The host part also removes `existing-init.json` from the state directory.
- The AWS part (`./dfr-run teardown`) deletes the stream, the CDC role and the host's policies as
  in clone mode, and of the database's side only the ingress rule the access script recorded:
  `would revoke: ingress rule sgr-… on sg-… (tcp 3306 from sg-…)`, revoked by id after the
  typed word, and only when its group, source, port and both tags are still as recorded
  ([using an existing database](#using-an-existing-database)). A rule that differs, a dfr-tagged
  rule it did not record, or a rule with only dfr's description is kept and named for you. With
  `kept_shared` (a rehearsal reading the service's stream) the rule stays too. Of parameter
  groups it looks only for dfr's own, `dfr-<h8>` (an existing-mode preparation makes none).

**Another configuration** (a rehearsal's file, [rehearsal](#rehearsal-before-the-cut-over),
step 7) is taken down with the program itself, as root, since the `dfr` wrapper runs a teardown
as root for the service's file only (`dfr --config rehearsal teardown` runs as the service user,
and refuses). Run without root it refuses with `error: teardown runs as root: run it with sudo`,
then `next: the dfr wrapper runs it as root for the service's file only, so the program itself, as
root, with this one:` and the command (the service's own file keeps its refusal, which says to run it
through the `dfr` wrapper). Its host part leaves the service alone:
- the preview's first row is `! service  not touched: its unit runs only
  /etc/dsql-fallback-replicator/config.yaml; stop this file's run first, if it runs (Ctrl-C in
  its terminal)`, and when the file reads the service's Kinesis stream a `kept:` row says what
  the service still uses: `the CDC and Kinesis streams, the CDC role, the host's policies and the
  parameter group: /etc/dsql-fallback-replicator/config.yaml uses them too`;
- its steps say `· the service's unit is not touched: it runs only
  /etc/dsql-fallback-replicator/config.yaml`, and its verdicts never say `run is off`;
- a resync running refuses it, in a terminal or in a unit (`teardown refused: a resync is
  running`, exit 1, with the command to run once it has ended), and a `config.yaml` it cannot
  read refuses it too: `teardown refused: cannot tell whether
  /etc/dsql-fallback-replicator/config.yaml uses this Kinesis stream too` (exit 2, nothing
  changed);
- its record is in the same state directory: `teardown.json` gets the optional `config` (the
  file's absolute path) and, when the stream is shared, `kept_shared` (`true`), and
  `teardown-facts.json` the optional `config`. Both are written only for another file; `dfr`,
  `dfr start` and the service's `dfr teardown` ignore a record or facts that name another file.

Its AWS part, `./dfr-run teardown-<stem>`, reads the record: with `kept_shared` it deletes only
the clone (when `delete` was typed, with the tag check, deletion protection and final snapshot
above) and its security group, and lists everything else under `kept:`; without it (a file of
its own streams) it deletes as step 2 does. A host part of its that stopped short is
finished with the same `sudo` command, never with `dfr teardown`.

---

## Downtime tolerance and Kinesis retention

The Kinesis retention period is how long the target or the replicator can be down without losing
changes. `init` warns below `source.min_retention_hours` (168 h; an error with
`--strict`). Choose it from the longest outage you must survive, for example a long weekend
plus the time to notice:

```bash
aws kinesis increase-stream-retention-period --stream-arn <arn> --retention-period-hours 336
```

The maximum is 8760 hours (365 days). Retention beyond 24 hours is charged as extended
retention, and beyond 7 days as long-term retention; see
[Kinesis Data Streams pricing](https://aws.amazon.com/kinesis/data-streams/pricing/).

A longer retention also keeps more state: watermarks and tombstones are kept for the retention
plus DSQL's 7 days of undelivered changes plus a day, and complete transactions stay in the
ledger for the retention (`evidence.ledger_retention_hours`).

Watch the headroom long before the retention runs out: `dfr status` shows it as `Safety
margin` (`headroom_low` below 50% of the retention, `headroom_critical` below 10%), and `run`
publishes it as the `RetentionHeadroomHours` metric. Kinesis's own
`GetRecords.IteratorAgeMilliseconds` (`AWS/Kinesis`) shows how far behind the reader is. They are
metrics for your own dashboards or monitoring; while `run` or the host is down nobody is told
([known limitations](#known-limitations)).

---

## Security: IAM, database accounts and TLS

### IAM least privilege

The replicator authenticates to AWS with the instance profile only; the configuration holds no
access keys. The host's role gets two inline policies, named after the deployment
([a](#a-infrastructure), step 3; `<h8>` is the first 8 hex digits of the SHA-256 of
`source.kinesis_stream_arn`), filled in from the configuration:

| Policy | Action | Resource | Why |
|---|---|---|---|
| base: `dsql-fallback-replicator-<h8>`, by the preparation script | `kinesis:DescribeStreamSummary`, `kinesis:ListShards`, `kinesis:ListStreamConsumers`, `kinesis:GetShardIterator`, `kinesis:GetRecords` | the Kinesis stream | read CDC records |
| | `dsql:GetStream`, `dsql:ListStreams` | the cluster and its streams | CDC stream status; init finds the stream |
| | `dsql:DbConnect` | the cluster | catalog, canary, verify, resync (the dedicated role; `dsql:DbConnectAdmin` instead when `source.database_role` is `admin`) |
| | `cloudwatch:PutMetricData` | `*`, limited to the namespace | metrics |
| | `sns:Publish` | the topic | only when `observability.sns_topic_arn` is set |
| target: `dsql-fallback-replicator-target-<h8>`, by the clone script | `secretsmanager:GetSecretValue` | the target secrets | target credentials |
| | `rds-db:connect` | the database users on the clone | only with IAM database authentication |

The target policy is written on the cut over day, once the clone exists (for a secret or IAM);
the clone script writes it again on each run, with the secrets of the configuration it writes. The CDC role
`dfr-dsql-cdc-<h8>` (DSQL assumes it, trusting only this cluster's streams in this account) has
its own policy `dfr-dsql-cdc-kinesis-<h8>`: `kinesis:PutRecord` and `kinesis:PutRecords` on the
stream, and `kms:GenerateDataKey` through Kinesis. A host prepared by an earlier version keeps
its policy `dsql-fallback-replicator` next to the new one; the teardown's AWS part deletes it
too when it names this deployment's stream ([m](#m-taking-the-fallback-down)). With the
CloudFormation form the stack holds the base policy and the CDC role, and the clone script still
writes the target policy.

If the Kinesis stream uses a customer managed KMS key, the base policy also allows `kms:Decrypt`
on that key, only through Kinesis (`kms:ViaService` `kinesis.<region>.amazonaws.com`): the
preparation script reads the stream's key (`describe-stream-summary`, `kms describe-key`) each
time it writes the policy, so a statement added by hand is not needed and would be replaced. The
AWS managed key `alias/aws/kinesis` needs no KMS permission. The CloudFormation template creates
the stream with the AWS managed key and has no such statement.

### The admin shell's policy

The admin shell's credentials need the actions its scripts call ([getting started, Part A.
Before you begin](getting-started.md#part-a-before-you-begin) lists them). `dfr setup admin-policy` on the host
prints them as one IAM policy for this deployment, on standard output (2-space JSON), and a note
on standard error: printed, never applied. It makes no AWS call (on the host it reads the
instance's id and role from instance metadata). Hand it to your IAM team, who attach it, or what
they make of it, to the admin shell's role:

```bash
dfr setup admin-policy > dfr-admin-policy.json
```

- **Every name is this deployment's**, from the configuration: the Kinesis stream, the DSQL
  cluster, the CDC roles (`dfr-dsql-cdc-<h8>`, and an earlier version's `dfr-dsql-cdc`, which the
  teardown deletes too), the host's role, the setup stack, dfr's parameter group, the original,
  the clone and its instance (`<clone>-1`), and the host's instance for `ssm:SendCommand` with
  the one document `AWS-RunShellScript`. Off the host the instance and the role are placeholders
  (`<instance-id>`, `<replicator-instance-role>`), and so is the original when `target.clone_of`
  is not set; the note names each.
- **A `*` stands only where the configuration has no name**: the actions IAM scopes to no
  resource (`ec2:DescribeSecurityGroups`, `ec2:DescribeNetworkInterfaces`,
  `ssm:DescribeInstanceInformation`, `ssm:GetCommandInvocation`: the Sid `Read`); what AWS names
  when it makes it (a CDC stream, under the cluster; the clone's managed secret, `rds!*`; the final
  snapshot, after the clone's name); what the original has that the configuration does not name
  (its writer instance, which is read; its parameter, subnet and option groups; a KMS key, read
  with `kms:DescribeKey`; its Enhanced Monitoring role, passed to `monitoring.rds.amazonaws.com`
  only); and the clone's security group, matched by its `Name` tag (`dfr-fallback-db-<clone>`).
  No statement names a network range.
- **The deletes name only what dfr made**: the clone and its instance, their final snapshot,
  dfr's parameter groups, the CDC roles, the host's policies, the streams and the setup stack.
  The original is read and restored from, never changed. An instance you added to the clone is
  yours to delete: the policy names the one the clone's script made.
- **The Sids begin with their step**: `Read`, `Prepare` (the preparation, a new CDC stream, the
  CloudFormation form, `ssm:SendCommand`), `CutOverDay` (the clone) and `Teardown` (the AWS part).
  Each grant is given once, in the first step that needs it. A key of the original's own (a
  customer managed KMS key) gets `kms:CreateGrant` in `CutOverDayKmsGrant`, only through RDS
  (`kms:ViaService` = `rds.<region>.amazonaws.com`) and for an AWS resource
  (`kms:GrantIsForAWSResource`): RDS asks the caller for a grant when it restores with that key.
- **One step's policy**: `dfr setup admin-policy --step prepare` (or `cut-over-day`, `teardown`)
  prints that step's document whole: the `Read` statements, the step's own and what it uses of
  another step (every step's scripts come through `dfr-fetch`, `ssm:SendCommand`; the clone also
  writes the host's policy), so each can be a managed policy of its own. Attached together they
  overlap, which IAM allows.
- **Its size.** IAM counts a policy without whitespace: a managed policy holds 6,144 characters,
  a role's inline policies 10,240 together. An Aurora MySQL deployment's is about 7,600 with
  typical names, and the note says so (`! 7,583 characters, more than a managed policy holds
  (6,144): attach it inline (up to 10,240), or one managed policy a step, each whole with --step
  …`): attach it inline, or one managed policy a step with `--step` (each fits, at AWS's longest
  names). The others fit a managed policy.
- **The access script** (`target.existing`, [using an existing
  database](#using-an-existing-database)) needs these, which `dfr setup admin-policy` prints as
  its `Access` step instead of `CutOverDay` (`--step access` prints that step alone; the
  database's VPC is the placeholder `<the database's VPC>`, for your IAM team to fill):
  - `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `ec2:DescribeSecurityGroups`,
    `ec2:DescribeSecurityGroupRules`, `ec2:DescribeNetworkInterfaces` and
    `ssm:DescribeInstanceInformation`: describe actions, which IAM scopes to no resource;
  - `secretsmanager:DescribeSecret` on the configured secrets' ARNs, and `kms:DescribeKey` on
    their keys;
  - `iam:PutRolePolicy` on the host's role, `ssm:SendCommand` on the host's instance and the
    `AWS-RunShellScript` document, and `ssm:GetCommandInvocation`;
  - only with `INGRESS_GROUP=`, each with the condition `ec2:Vpc` =
    `arn:<partition>:ec2:<region>:<account>:vpc/<the database's VPC>`:
    `ec2:AuthorizeSecurityGroupIngress` on that group and on `security-group-rule/*`;
    `ec2:CreateTags` on `security-group-rule/*` with `ec2:CreateAction` =
    `AuthorizeSecurityGroupIngress`; and `ec2:RevokeSecurityGroupIngress` on the recorded group
    (a rule replaced by a new one).

  Its teardown adds `ec2:RevokeSecurityGroupIngress` on the recorded group and
  `iam:DeleteRolePolicy` on the host's role. None of them is an RDS write: no statement may allow
  `rds:Modify*`, `rds:Reboot*` or `rds:Delete*` on the database. The host's role gains only
  `secretsmanager:GetSecretValue` on the configured secrets (the `admin_credentials` secret
  included: a standing grant, since a rollback needs it in an emergency), `rds-db:connect` on
  `dbuser:<resource-id>/<user>` for IAM users, and `kms:Decrypt` on a secret's customer managed
  key, only through Secrets Manager and only for that secret.

Try it in a [rehearsal](#rehearsal-before-the-cut-over) before the cut over day: a refused call
names its action (`AccessDenied`) and the script stops there; run it again once the policy has
it.

### Database accounts

**The default setup** (`dfr configure`): the DSQL `admin` role and one target account, the
admin user RDS created with the cluster, from a Secrets Manager secret. Nothing is to create on
either database: init creates the canary schema and table as admin, and that user has every
target privilege the replicator needs. The cost is privilege: the long-running process can change the schema.
init names it as a note, shown with `--verbose`, when the account is the cluster's admin user (an
RDS-managed secret, or the one `dfr setup clone` wrote), and as a `!` otherwise (on PostgreSQL,
`rds_superuser`). The secret is the original cluster's until the cut over day; then
`dfr setup clone` has RDS manage the **clone's** master password
(`modify-db-cluster --manage-master-user-password`), writes the host's target policy with that
secret and puts it in the host's `config.d/50-clone.yaml` (`target.credentials.secret_arn`)
through Session Manager. Keep the
original's secret only for a test of a few days: RDS rotates a managed secret every 7 days by
default, changing only its own cluster's password, so the clone stops matching it and `run` can
no longer connect.

**Dedicated accounts**, for least privilege: two target accounts keep the long-running process at
DML privileges, and a DSQL role of its own limits what is read. `dfr setup sql` prints the
statements for your engine.

- **run account** (`target.credentials`): SELECT, INSERT, UPDATE, DELETE on the replicated tables
  and on `_dfr_meta`. On Aurora PostgreSQL also `GRANT SET ON PARAMETER session_replication_role`
  (PostgreSQL 15 or later) and USAGE on the `_dfr_meta` sequences. `init` connects as this account,
  applies the session settings and probes every privilege; it lists the missing ones. On Aurora
  PostgreSQL, init (as the admin account, which creates `_dfr_meta`) grants this account DML on
  `_dfr_meta` itself whenever some of it is missing (the first init, a migration's new tables); if
  it cannot, it prints the statements and who must run them.
- **admin account** (`target.admin_credentials`): used by `init` (creates and migrates
  `_dfr_meta`), `rollback --apply` (advances sequences with `setval` or `ALTER TABLE ...
  AUTO_INCREMENT`, re-creates triggers) and the `admin state` and `admin dlq purge` commands.
  On Aurora MySQL with `drop-and-restore`, it also needs TRIGGER on the replicated databases.
  Aurora has no SUPER, so a restored trigger gets this account as its DEFINER and runs with its
  privileges: grant it what the trigger bodies read and write.

The DSQL role (`source.database_role`, other than `admin`) needs SELECT on the replicated tables
and USAGE and CREATE on the canary schema. Secrets never appear in logs, errors or `status`. The replicator
opens no listening port.

**On an existing database** (`target.existing`), which others may use, dedicated accounts are
the better default: init warns when the run account looks like the master user. In order:
1. `dfr setup sql` on the host prints the statements for the two accounts (their grants on the
   replicated tables and `_dfr_meta`);
2. the database's owner runs them (dfr runs nothing on the database outside `_dfr_meta`);
3. a Secrets Manager secret per account, its JSON `{"username": "...", "password": "..."}`;
4. `dfr config set target.credentials.secret_arn=<arn>` (and
   `target.admin_credentials.secret_arn=<arn>`);
5. the access script again in the admin shell (`cd ~/dfr-setup && ./dfr-run access`): it puts
   the new secrets in the host's target policy.

The master user's secret is refused by the access script unless `MASTER_SECRET=yes`. IAM users
on PostgreSQL (`iam_auth: true`) need `rds_iam` granted by the owner and IAM database
authentication turned on by the owner: dfr never turns it on. The `admin_credentials` secret is
a standing grant of the host's role, since a rollback needs it in an emergency. The teardown
leaves the accounts in place and prints their statements for the owner
([m](#m-taking-the-fallback-down)).

Each of `target.credentials` and `target.admin_credentials` takes exactly one of:

| Option | The password | After a password change |
|---|---|---|
| `secret_arn` (recommended) | in Secrets Manager; nothing on the host | nothing: after an authentication failure `run` reads the secret again |
| `iam_auth: true` and `username` | none: a token from the instance role (`rds-db:connect`) | nothing to change |
| `password_env` and `username` | the simplest without Secrets Manager: in a root:dfr 0640 file on the host | `dfr config set-password NAME`, change it in the database, then `dfr start` (it restarts `run` with it) |

#### Passwords in an environment file (`password_env`)

`password_env` names an environment variable (capitals, digits and `_`), never the password:

```yaml
target:
  credentials:
    username: dfr_run
    password_env: DFR_TARGET_PASSWORD
  admin_credentials:
    username: dfr_admin
    password_env: DFR_ADMIN_PASSWORD
```

The variables live in `/etc/dsql-fallback-replicator/env`, owned by root, group `dfr`, mode
0640 like `config.yaml`: only root and the service user can read it. The unit reads it
(`EnvironmentFile=`) each time the service starts; the `dfr` wrapper names it in `DFR_ENV_FILE`
and every command reads it with the same rules. An `export` in your shell does not reach those
commands (`sudo` drops it). Do not put AWS keys in the file: the instance role gives the
replicator its AWS credentials.

Write a password with `config set-password`, on the host in a terminal. It says which
variable it would change, asks for the password twice and never shows it (the password typed
twice is its confirmation; Enter at the first question changes nothing), takes none from an
argument or a pipe (so it is in no shell history and no process list), creates the file root:dfr
0640 when it is missing, and keeps its other lines and comments:

```
$ dfr config set-password DFR_TARGET_PASSWORD
would change /etc/dsql-fallback-replicator/env: DFR_TARGET_PASSWORD (the run
account's password_env; it replaces the one there)

Password for DFR_TARGET_PASSWORD (not shown; Enter: change nothing):
Again:
password written: DFR_TARGET_PASSWORD in /etc/dsql-fallback-replicator/env
(root:dfr 0640)

next: apply it: this starts replication with it (it checks, then asks):
    dfr start
```

Its `next:` is `dfr start` once replication has started (it checks that the target takes the
password, then restarts or starts `run` after asking), and no command before the first start
(`next: replication uses it when it starts, on the cut over day`).

The passwords are in neither the configuration nor a command line, and the replicator never
prints them: errors, `status` and its logs mask them. They are in the environment of `run` and of
its verification process, though, which root and `dfr` can read (`/proc/<pid>/environ`), and if
one of them crashes with a core dump, systemd-coredump (where it handles core dumps) writes that
environment into the core dump's journal entry. Secrets Manager avoids both. `run` never uses
the admin account: to keep its password out of the service, add a drop-in with `sudo systemctl
edit dsql-fallback-replicator` that holds `[Service]` and `UnsetEnvironment=DFR_ADMIN_PASSWORD`
(the commands still read it from the file).

Without the tool (before it is installed, for example), create the file empty with its owner and
mode first: created by `sudoedit`, it would get root:root and the umask's mode (0644 usually), and
every user on the host could read it. Then write it through `sudoedit`: the passwords reach no
command line, `ps` or shell history. `sudoedit` edits a copy in `/var/tmp` with your editor; with
vim, `SUDO_EDITOR='vim -n -i NONE' sudoedit ...` keeps them out of a swap file and `~/.viminfo`.

```bash
sudo install -m 0640 -o root -g dfr /dev/null /etc/dsql-fallback-replicator/env
sudoedit /etc/dsql-fallback-replicator/env
```

One `NAME='value'` line per variable, for example `DFR_TARGET_PASSWORD='...'` and
`DFR_ADMIN_PASSWORD='...'` with the passwords in place of the dots. In single quotes the value is
taken as written; a password that holds a `'` goes in double quotes with a `\` before each `"`,
`\`, `` ` `` and `$`. No `export`, comments only on lines of their own. systemd skips a line it
cannot read, and logs one with a bad name, value included; the commands refuse the file instead
and name the line (never its text), so a `dfr` command right after writing it (`dfr status`, or
`dfr check` before the first run) finds a mistake before the service does. The file may also hold
`DFR__...` configuration overrides: the service and the commands both get them.

Check it without printing it: `sudo stat -c '%U:%G %a' /etc/dsql-fallback-replicator/env` shows
`root:dfr 640`. The commands refuse a file that other users could read or change: other users'
permission bits, a group-writable file, an owner other than root or `dfr`, or a group `dfr` is
not in (they do not look at ACLs). A missing or empty variable stops every command with its name
and this file; nothing prints its value.

To change a password, write the new one into the file first (`dfr config set-password NAME`),
then change it in the database, then `dfr start` right away (it restarts `run`): `run` reads the
file only when
it starts, and until then a new connection of it fails authentication and stops it. Commands
through `dfr` use the new value at once. Change it in the database so that neither the client's
history nor a statement log keeps it: in psql, `\password dfr_run` (it prompts, and sends only a
hash); in the mysql client, `ALTER USER 'dfr_run'@'%' IDENTIFIED BY '...'` (the client leaves
statements with `IDENTIFIED` out of its history, and MySQL writes such statements to its logs
with the password masked).

### TLS

Every connection is encrypted and the server's certificate and host name are verified
(`verify-full`):

- the target against the Amazon RDS global CA bundle shipped with the replicator (Aurora and RDS
  certificates are not signed by a public CA). In another partition, or with a newer bundle, set
  `target.tls_ca_file`.
- DSQL against the Amazon Trust Services roots shipped with the replicator (DSQL endpoints chain
  to Amazon Root CA 1); `source.tls_ca_file` replaces them.

`target.tls: require` encrypts without verifying: a host on the network path could pose as the
target and receive the password. `init` warns about it. `disable` is accepted only for a loopback
host (local tests).

---

## Known limitations

- Nothing alerts you when `run` or the host stops: the tool sets up no monitoring outside `run`. Check `dfr status`
  regularly, or watch the host with your own monitoring (for example the systemd unit `dsql-fallback-replicator`,
  or the EC2 instance's status checks). `run`'s SNS notices (`observability.sns_topic_arn`) cover verdict changes
  while `run` is alive. If `run` or the target stays down longer than the Kinesis retention (168h by default), the
  changes in between are lost and the clone is no longer a way back: reload with `admin resync`
  ([g](#g-kinesis-retention-exceeded)).
- Running at the same time as the migration's forward CDC creates a loop. The replicator cannot
  detect it and relies on the operator's answer that the migration has finished (the question of
  `dfr start` and `dfr init`, or `--confirm-migration-complete` in a script).
- Tables without a primary key cannot be replicated (a delete cannot be applied); exclude them.
- Tables whose key became a UUID in the migration (`CONVERT_TO_UUID`) cannot be replicated unless
  the target key type also changed.
- One replicator per CDC stream; DSQL allows 5 CDC streams per cluster, so at most 5 replicators
  per DSQL cluster. They share the canary table: keep the same `source.canary_schema` on all of
  them. The CDC stream carries every change of the cluster, and each replicator takes every
  `_dfr_canary` change as its own, whatever its schema, keeping the largest `seq`. With schemas
  of their own, the counters differ: once the replicator with the larger `seq` stops, the
  others' canaries never replace it and stall. `admin state drop` keeps a canary another
  replicator writes ((m) step 1).
- The target is not transactionally consistent: rows converge by last-writer-wins per key. At a
  rollback, a transaction in flight may be partly applied; the transaction ledger names it. Changes
  within the replication lag can be lost (RPO = end-to-end lag = canary lag).
- Continuous verification needs DSQL. Changes after a DSQL failure are reported as not verified
  since the last match.
- DDL is not replicated. After a schema change in DSQL, change the target and refresh the mapping by hand; if DDL
  happens between catalog refreshes and DSQL does not answer, affected records follow the policy (dead letter or
  stop).
- With `target.existing`: a custom endpoint, a CNAME or an address, and a database in another
  Region or another account, are not supported (use a continuous replica's steps
  without `target.existing`, [using it as a continuous replica](#using-it-as-a-continuous-replica));
  a database in another VPC needs its rule by hand. One dfr deployment per database: another
  setup's `_dfr_meta` is refused (`other_setup_existing`).
- `interval` arrives as an approximation (a month is 30.4375 days; '2 years' is written as
  '730 days 12:00:00' on a PostgreSQL target). `timetz` arrives normalised to UTC; the original
  offset is lost. `init` lists every such column as a mapping warning. Rows copied before the cut
  over keep their exact values; verify compares both in the CDC form, so they are not reported.
- MySQL targets cannot hold NaN, Infinity, out-of-range dates or ±infinity timestamps
  (`policy.lossy` decides; a key column's value is always rejected).
- A MySQL DATETIME/TIMESTAMP/TIME without (n) keeps whole seconds; DSQL `now()` fills 6, so set
  `policy.fractional_seconds: round` (key columns: declare them with (6)). `policy.lossy: null`
  does not apply to fractional seconds (a timestamp is never written as NULL for them); init
  warns about such columns.
- On MySQL a primary key column cannot be `FLOAT`: MySQL compares it with the value in a
  `WHERE` as a double, so deletes of most keys with a fraction would find no row. The mapping
  marks such tables infeasible; make the column `DOUBLE`.
- Schema, table or column names that contain `%` cannot be replicated (the drivers read `%` as a
  placeholder marker); the mapping marks such tables infeasible. On Aurora MySQL a
  `mapping.column_expressions` entry cannot contain `%s` for the same reason (write `CONCAT('%', 's')`).
- A `mapping.column_expressions` entry is SQL the service runs on the target as its own user,
  so it must stay one expression around `{value}`: the configuration refuses comments (`--`,
  `/* */`, and `#` on MySQL), `;`, backslashes, dollar quotes, line breaks, quotes or parentheses
  left open and `{value}` inside quotes. The commands also refuse a configuration file its group
  or other users can change, or one that belongs to another user than root (install it
  root:dfr 0640).
- Tables created in DSQL after the cut over are not replicated until you create them on the
  target and add them ([c](#c-adding-and-excluding-tables)).
- During replication the target does not enforce foreign keys (orphans in between are normal).
  An application reading the target during replication must allow for that.
- MySQL triggers cannot be skipped per session: init saves and drops the ones on replicated
  tables and `rollback --apply` re-creates them (DSQL has no triggers; their effects already
  arrive as CDC records, so firing them again would apply them twice).
- Columns left out by the migration keep their old values in existing rows and get NULL or the
  default in new rows after a rollback.
- A NOT NULL date column whose zero dates became NULL in the migration needs `policy.zero_date`.
- The host has no RDS permission, so the target's identity comes from the SQL the clone answers
  (its writer and member instances): an address that reaches another cluster is refused when the
  two share no instance, and one the server cannot tell apart is a warning that `rollback --apply`
  refuses until `--force` ([why run does not start](#why-run-does-not-start)).
- Returning to DSQL after a rollback needs a full reload ([returning to DSQL](#returning-to-dsql-after-a-rollback)).
- One replicator per PostgreSQL database (a transaction cannot span databases).
- The watermark table grows to the number of live rows of the replicated tables, and Aurora I/O
  is about twice the replicated data (one watermark write per row write).
- With the binlog on, Aurora MySQL logs every replicated change; a session cannot turn it off
  without SUPER. Turn the binlog off if nothing reads it.
- No RDS Proxy (session variables would pin sessions; with `target.existing` the configuration refuses one) and no
  AWS Advanced Python Wrapper: a target failover takes the DNS update plus the reconnect backoff (tens of seconds).
  Kinesis keeps the records meanwhile.
- IAM database authentication is not verified for Aurora MySQL targets; use Secrets Manager.
- Beyond the Kinesis retention, original records are kept only in the dead-letter queue and
  holds.
- CDC streams created before 2026-10-01 may lack transaction metadata; the ledger then has no
  completeness evidence (`status` says so).
- DSQL `numeric` allows precision 1000, MySQL `DECIMAL` 65: larger values follow `policy.lossy`.
- `bpchar` arrives without trailing spaces; `char(n)` columns on either engine compare equal.
