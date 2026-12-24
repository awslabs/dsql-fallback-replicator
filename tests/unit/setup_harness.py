# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""The admin shell's scripts (``setup``, ``setup clone``) run under bash with a stub ``aws`` that
records its arguments and answers as an account would: what the script creates is absent until
it creates it, and Session Manager runs on an Online host. ``leaked_aws_lines`` finds an answer
the script let through to its output (D34); w3-prepare and w3-forms use the harness as it is."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional, Sequence

import pytest

from dsql_fallback_replicator.config.model import ReplicatorConfig

KINESIS = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/dfr-cdc"
CLUSTER = "exampleclusterid0123456789"
HOST = "app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com"
INSTANCE = "i-0123456789abcdef0"
ORIGINAL_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-orig-AbC123"
CLONE_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:rds!cluster-clone-XyZ789"
DEDICATED_SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:dfr-admin-QwE456"
CREATED = "2026-12-01T04:59:00.123000+00:00"
# CREATED as the AWS CLI v2 prints an epoch time (Kinesis's, DSQL's) outside UTC: in the local zone
# (its tzlocal), which the teardown reads as no time; it exports TZ=UTC (the benchmark review of
# 2026-12-09, rank 1 B). RDS's times are ISO in UTC on the wire, whatever TZ says.
LOCAL_CREATED = "2026-12-01T13:59:00.123000+09:00"
SERVICE_CONFIG = "/etc/dsql-fallback-replicator/config.yaml"


def not_found(code: str) -> str:
    """What the AWS CLI does when the service answers that the resource does not exist."""
    return f'echo "An error occurred ({code}) when calling the Describe operation: not found" >&2; exit 254'


def created_in_tz(variable: str = "t") -> str:
    """A stub arm's shell that sets ``variable`` to CREATED under TZ=UTC, else to the same moment
    in +09:00 (LOCAL_CREATED), as the AWS CLI v2 prints Kinesis's and DSQL's epoch times: a
    teardown that did not export TZ=UTC reads it as no time, and keeps what it names."""
    return f'if [ "${{TZ-}}" = UTC ]; then {variable}={CREATED}; else {variable}={LOCAL_CREATED}; fi'


def refused(code: str = "AccessDenied") -> str:
    """An AWS error that is no answer: expired credentials, AccessDenied, throttling."""
    return f'echo "An error occurred ({code}) when calling the Describe operation: no" >&2; exit 254'


def denied(action: str, code: str = "AccessDeniedException", waiter: str = "") -> str:
    """What the AWS CLI says when IAM denies a call: AWS's answer names the action (``is not
    authorized to perform``). ``waiter``: a waiter's name (``aws … wait``), whose answer names no
    operation."""
    call = (f"Waiter {waiter} failed: An error occurred ({code})" if waiter
            else f"An error occurred ({code}) when calling the {action.split(':', 1)[1]} operation")
    return (f'echo "{call}: User: arn:aws:sts::111122223333:assumed-role/Admin/me is not authorized to perform:'
            f' {action} on resource: x because no identity-based policy allows the {action} action" >&2; exit 254')


def clone_config(engine: str = "aurora-mysql", **target: object) -> ReplicatorConfig:
    data: dict = {"engine": engine, "host": HOST, "clone_of": "app", "credentials": {"secret_arn": ORIGINAL_SECRET}}
    if engine == "aurora-postgresql":
        data["database"] = "app"
    data.update(target)
    return ReplicatorConfig.model_validate({
        "source": {"cluster_id": CLUSTER, "kinesis_stream_arn": KINESIS, "database_role": "admin"},
        "target": data})


# What a mutating call answers (the AWS CLI prints the resource): the script never shows it.
MADE = '{"DBCluster": {"Status": "creating"}}'
CLUSTER_ARN = "arn:aws:rds:ap-northeast-2:111122223333:cluster:app-fallback"
INSTANCE_ARN = "arn:aws:rds:ap-northeast-2:111122223333:db:app-fallback"
# The original writer's settings, as the text output gives them (create-db-instance copies them).
WRITER_SETTINGS = "db.r7g.large\\tdefault.aurora-mysql8.0\\trds-ca-rsa2048-g1\\t0\\tNone\\tFalse\\tNone\\tNone\\tFalse"

# The shell's AWS identity, which a script run by dfr-run 6 checks before its preview (G04): the
# account of the configurations here (their Kinesis stream's).
STS = "\"sts get-caller-identity\"*) printf '111122223333\\tarn:aws:iam::111122223333:user/admin\\n';;"

# The account, as a case statement over the stub's arguments: earlier arms win, so a test puts
# its own answers first. The clone and its instance exist once the script created them.
DEFAULTS = (
    STS,
    '*describe-instance-information*) echo Online;;',
    # The clone script's ownership check of a target there already (D-SAFE-3): dfr's, tagged at its
    # creation with the original's name. The teardown's query (Value | [0], spaced) is not this one.
    '*"].Value|[0] --output"*) echo app;;',
    "*SecretStatus*) printf 'available\\tactive\\n';;",
    '*DBInstanceStatus*|*"[0].Status "*) echo available;;',
    # The clone's read of the stream (its retention and creation time, for the age check and the
    # deadline its end names): in UTC only under TZ=UTC, as the AWS CLI prints an epoch time.
    f'*"RetentionPeriodHours,StreamCreationTimestamp"*) {created_in_tz()}; printf \'168\\t%s\\n\' "$t";;',
    "*RetentionPeriodHours*) echo 168;;",
    f"*PubliclyAccessible*) printf '{WRITER_SETTINGS}\\n';;",
    "*KeyId*) echo alias/aws/kinesis;;",
    "*describe-key*) printf 'AWS\\tarn:aws:kms:ap-northeast-2:111122223333:key/aws-managed\\n';;",
    # The clone script's read of a clone there already: its creation time and status, as AWS
    # answers (the teardown's longer [ClusterCreateTime,Status,...] query is not this one).
    f'*"[ClusterCreateTime,Status] "*) printf \'%s\\tavailable\\n\' {CREATED};;',
    f"*CreateTime*) echo {CREATED};;",
    # The Kinesis stream's, as the teardown asks it (rank 1 B): in UTC only under TZ=UTC.
    f'*CreationTimestamp*) {created_in_tz()}; echo "$t";;',
    "*IsClusterWriter*) echo app-1;;",
    "*DBInstanceClass*) echo db.r7g.large;;",
    f"*DBClusterArn*) printf 'aurora-mysql\\t8.0.mysql_aurora.3.08.0\\tTrue\\t{CLUSTER_ARN}\\n';;",
    f"*DBInstanceArn*) printf 'mysql\\t8.0.40\\tTrue\\t{INSTANCE_ARN}\\n';;",
    "*MultiAZ*) echo True;;",
    "*describe-db-cluster-parameter-groups*|*describe-db-parameter-groups*) echo group;;",
    f"*describe-network-interfaces*) printf 'interface\\t{INSTANCE}\\n';;",
    "*DBSubnetGroup*) echo app-subnets;;",
    "*VpcSecurityGroupId*) printf 'sg-1\\tsg-2\\n';;",        # text output: tabs between the ids
    f"*Endpoint*) echo {HOST};;",
    f"*restore-db-*) touch target-made; echo '{MADE}';;",
    f"*create-db-instance*) touch instance-made; echo '{MADE}';;",
    "*DBClusterIdentifier*) if [ -e target-made ]; then echo app-fallback; "
    f"else {not_found('DBClusterNotFoundFault')}; fi;;",
    "*\"--db-instance-identifier app-fallback-1 \"*DBInstanceIdentifier*) if [ -e instance-made ]; then echo x; "
    f"else {not_found('DBInstanceNotFound')}; fi;;",
    f"*DBInstanceIdentifier*) if [ -e target-made ]; then echo x; else {not_found('DBInstanceNotFound')}; fi;;",
    f"*--manage-master-user-password*) touch secret-made; echo '{MADE}';;",
    f'*"-identifier app "*MasterUserSecret*) echo {ORIGINAL_SECRET};;',
    f"*MasterUserSecret*) if [ -e secret-made ]; then echo '{CLONE_SECRET}'; else echo None; fi;;",
    "*VpcId*) echo vpc-1;;",
    "*group-name,Values*) echo None;;",
    "*create-security-group*) echo sg-new;;",
    # The clone script's last wait (setup_cmd._permission_lines): AWS has applied the host's policy.
    '"ssm send-command"*dfr-secret.json*) echo command-secret;;',
    '*"--command-id command-secret"*"--query StandardOutputContent"*) echo steady;;',
    '"ssm send-command"*) echo command-1;;',
    '*"--query Status "*) echo Success;;',
    '*"--query StandardOutputContent"*) echo reachable;;',
    '*"--query StandardErrorContent"*) ;;',
)


# The preparation's account (dfr setup): nothing it creates is there until it creates it, and what
# it changes answers as AWS does (the script never shows it). Given as cases, before DEFAULTS.
DSQL_STREAMS = f"arn:aws:dsql:ap-northeast-2:111122223333:cluster/{CLUSTER}/stream/*"
PREPARE = (
    STS,
    '"kinesis describe-stream-summary --stream-name dfr-cdc --region ap-northeast-2") if [ -e stream-made ]; '
    f"then echo s; else {not_found('ResourceNotFoundException')}; fi;;",
    '"kinesis create-stream"*) touch stream-made;;',
    "*StreamDescriptionSummary.StreamStatus*) echo ACTIVE;;",
    "*MaxRecordSizeInKiB*) if [ -e stream-made ]; then printf '10240\\t24\\tNONE\\n'; "
    "else printf '10240\\t168\\tKMS\\n'; fi;;",
    "*StreamDescriptionSummary.KeyId*) echo alias/aws/kinesis;;",
    '"kinesis "*) echo \'{"StreamDescriptionSummary": {}}\';;',
    '"dsql list-streams"*) if [ -e cdc-made ]; then echo cdc-new; else echo None; fi;;',
    '"dsql create-stream"*) touch cdc-made; echo cdc-new;;',
    '*"--query status"*) echo ACTIVE;;',
    f'"iam get-role "*ArnLike*) echo "{DSQL_STREAMS}";;',
    f'"iam get-role "*) if [ -e role-made ]; then echo r; else {not_found("NoSuchEntity")}; fi;;',
    '"iam create-role"*) touch role-made; echo \'{"Role": {}}\';;',
    f'"iam get-role-policy"*) {not_found("NoSuchEntity")};;',
    '"iam "*) ;;',
    "*DBParameterGroupFamily*) echo aurora-mysql8.0;;",
    '*"DBClusterParameterGroup --output"*|*"DBParameterGroupName --output"*) echo app-params;;',
    "*create-db-cluster-parameter-group*|*create-db-parameter-group*) touch group-made; "
    "echo '{\"DBParameterGroup\": {}}';;",
    "*modify-db-cluster-parameter-group*|*modify-db-parameter-group*) echo '{\"DBParameterGroupName\": \"x\"}';;",
    '*"parameter-group-name dfr-"*) if [ -e group-made ]; then echo g; '
    f"else {not_found('DBParameterGroupNotFound')}; fi;;",
    '*"length("*) echo 0;;',
)


@dataclass
class Ran:
    code: int
    out: str
    err: str
    calls: list[str]
    directory: Path

    def file(self, name: str) -> str:
        return (self.directory / name).read_text()

    @property
    def answers(self) -> list[str]:
        """Every line the stub aws printed (what the account answered)."""
        answers = self.directory / "answers"
        return answers.read_text().splitlines() if answers.exists() else []

    def host_command(self) -> str:
        """The command the script sent to the host through Session Manager (dfr-host-config.json)."""
        [command] = json.loads(self.file("dfr-host-config.json"))["commands"]
        return command


# A question waiting for its answer at the end of what a terminal shows: "Type WORD to …: " (the
# scripts' and dfr-run's, after the input typed before it was drained: bash 3.2's read -t 1).
_ASKING = re.compile(r"Type \S+ [^\n]*: ?$")


def asking(screen: str) -> bool:
    """Whether ``screen`` (plain text as shown so far) ends in a question: what a person types its
    answer after (G04: the scripts drain what was typed before the question)."""
    return bool(_ASKING.search(screen.replace("\r", "")))


# What a test left to type on the terminal that is this process's standard input (test_setup_forms'
# stdin_of): (that terminal's main side, the lines). run_script types each line once the script
# asks, as a person does: typed before the question, the script would drain it (G04).
TYPING: list[tuple[int, str]] = []


def run_typing(args: Sequence[str], terminal_fd: int, main_fd: int, typed: str, *, timeout: float = 120,
               **kwargs: Any) -> subprocess.CompletedProcess[str]:
    """``subprocess.run(args, stdin=<the pseudo-terminal>, capture_output=True, text=True)``, with
    each line of ``typed`` typed on ``main_fd`` once stdout or stderr ends in a question
    (``asking``), as a person types it (what was typed before it is drained, G04); the rest, if
    the run ends first, is never typed."""
    lines = typed.splitlines(keepends=True) if typed else []
    done = subprocess.Popen(args, stdin=terminal_fd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)
    got: dict[str, bytearray] = {"out": bytearray(), "err": bytearray()}

    def keep(stream: Any, into: bytearray) -> None:
        for chunk in iter(lambda: stream.read1(4096), b""):
            into.extend(chunk)
    readers = [threading.Thread(target=keep, args=(done.stdout, got["out"]), daemon=True),
               threading.Thread(target=keep, args=(done.stderr, got["err"]), daemon=True)]
    for reader in readers:
        reader.start()
    deadline = time.monotonic() + timeout
    answered = {"out": -1, "err": -1}
    while done.poll() is None and time.monotonic() < deadline:
        for name, buffer in got.items():
            if lines and len(buffer) != answered[name] and asking(output_plain(bytes(buffer).decode(errors="replace"))):
                answered[name] = len(buffer)
                os.write(main_fd, lines.pop(0).encode())
        time.sleep(0.05)
    if done.poll() is None:
        done.kill()
    done.wait()
    for reader in readers:
        reader.join(timeout=10)
    return subprocess.CompletedProcess(args, done.returncode, bytes(got["out"]).decode(errors="replace"),
                                       bytes(got["err"]).decode(errors="replace"))


def output_plain(text: str) -> str:
    from dsql_fallback_replicator.cli.output import plain
    return plain(text)


def bash_or_skip() -> str:
    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("bash is not installed")
    return bash


def run_script(script: str, directory: Path, cases: Sequence[str] = (), *, defaults: Sequence[str] = DEFAULTS,
               env: Optional[dict[str, str]] = None, name: str = "dfr-clone.sh") -> Ran:
    """``script`` saved as ``name`` in ``directory`` and run there as the guide does (bash, its
    waits without the pauses), with the stub aws answering ``cases`` first, then ``defaults``. The
    stub keeps every call in ``calls`` and every line it printed in ``answers``; HOME is
    ``directory/home`` unless ``env`` gives one."""
    bash = bash_or_skip()
    directory.mkdir(parents=True, exist_ok=True)
    stub = directory / "bin"
    stub.mkdir(exist_ok=True)
    calls, answers = directory / "calls", directory / "answers"
    arms = "".join(f"  {arm}\n" for arm in (*cases, *defaults))
    (stub / "aws").write_text(f'#!/bin/sh\necho "$*" >> {calls}\nout="{directory}/.aws-out.$$"\n'
                              f'( case "$*" in\n{arms}esac ) > "$out"\ncode=$?\n'
                              f'cat "$out" >> {answers}; cat "$out"; rm -f "$out"\nexit $code\n')
    (stub / "aws").chmod(0o755)
    (directory / name).write_text(re.sub(r"sleep \d+", "sleep 0", script))
    # HOME too: the setup script writes ~/dfr-setup/dfr-fetch and dfr-run, never the person's own.
    home = directory / "home"
    home.mkdir(exist_ok=True)
    environment = {**os.environ, "PATH": f"{stub}{os.pathsep}{os.environ['PATH']}", "HOME": str(home),
                   **(env or {})}
    if TYPING:
        main_fd, typed = TYPING[-1]
        done = run_typing([bash, name], 0, main_fd, typed, cwd=directory, env=environment)
    else:
        done = subprocess.run([bash, name], cwd=directory, capture_output=True, text=True, timeout=120,
                              env=environment)
    return Ran(done.returncode, done.stdout, done.stderr,
               calls.read_text().splitlines() if calls.exists() else [], directory)


def leaked_aws_lines(ran: Ran) -> list[str]:
    """The lines of the script's output (stdout and stderr, as dfr-run's log has them) that are a
    line the stub aws printed: an AWS output the script let through. One line per step (D34) says
    there is none, unless VERBOSE=yes."""
    answers = {line for line in ran.answers if line.strip()}
    return [line for line in (ran.out + ran.err).splitlines() if line in answers]


# --------------------------------------------------------------------------- the host's side of the packed transport


def fake_proc(root: Path, chain: Sequence[tuple[int, str]]) -> Path:
    """A /proc tree of ``chain``: (pid, name) from this process up, each the child of the next; the
    last one's parent is 1. ``host.via_session_manager(proc=..., pid=chain[0][0])`` reads it."""
    proc = root / "proc"
    for (pid, name), parent in zip(chain, [*[pid for pid, _ in chain[1:]], 1]):
        (proc / str(pid)).mkdir(parents=True, exist_ok=True)
        (proc / str(pid) / "stat").write_text(f"{pid} ({name}) S {parent} {pid} {pid} 0 -1 4194560 0 0 0\n")
    return proc


# What Run Command runs dfr setup under (its ppid chain): python, sudo, the document's sh, the worker.
RUN_COMMAND = ((4242, "python3"), (4241, "sudo"), (4240, "sh"), (4200, "ssm-document-wo"), (900, "amazon-ssm-agen"))
# ssh host 'dfr setup clone': no agent among the ancestors.
OVER_SSH = ((4242, "python3"), (4241, "sudo"), (4240, "bash"), (4230, "sshd"))


@dataclass
class HostRun:
    code: int
    out: str
    err: str


class _Stream:
    """A stream that says whether it is a terminal, keeping what is written."""

    def __init__(self, terminal: bool) -> None:
        import io

        self.buffer = io.StringIO()
        self.terminal = terminal

    def isatty(self) -> bool:
        return self.terminal

    def write(self, text: str) -> int:
        return self.buffer.write(text)

    def flush(self) -> None:
        pass

    def fileno(self) -> int:
        raise OSError("not a file")


def host_setup(root: Path, cfg: ReplicatorConfig, words: Sequence[str], *, config: str = SERVICE_CONFIG,
               ancestors: Optional[Sequence[tuple[int, str]]] = RUN_COMMAND, instance: Optional[str] = INSTANCE,
               stdin: object = "pipe", stdout_terminal: bool = False, record: object = None,
               role: str = "dfr-host") -> HostRun:
    """``dfr setup WORDS`` as this version's host runs it, through Session Manager by default: on
    EC2 (``instance``), stdin not a terminal (``stdin``: "pipe", "terminal" or None for a closed fd
    0), stdout a pipe, and the agent among the ancestors of a fake /proc (``ancestors``; None: /proc
    cannot be read). ``record``: the teardown's (host_state.current_teardown). The activity line
    goes to ``root/activity.log``. Its own patches, undone when it returns."""
    from dsql_fallback_replicator import activity, host, host_state
    from dsql_fallback_replicator.cli import commands
    from dsql_fallback_replicator.cli.main import main

    real = host.via_session_manager
    out, err = _Stream(stdout_terminal), _Stream(False)
    with pytest.MonkeyPatch.context() as patch:
        for name, value in (("ec2_instance_id", instance), ("instance_role", role),
                            ("ec2_security_group_ids", ["sg-0aaa1111bbbb2222c"])):
            patch.setattr(host, name, lambda *args, value=value, **kwargs: value)
        if ancestors is None:
            patch.setattr(host, "via_session_manager", lambda *args, **kwargs: real(proc=str(root / "no-proc")))
        else:
            proc = fake_proc(root, ancestors)
            first = ancestors[0][0]
            patch.setattr(host, "via_session_manager", lambda *args, **kwargs: real(proc=str(proc), pid=first))
        patch.setattr(commands, "load_config_from_args", lambda args: cfg)
        patch.setattr(host_state, "current_teardown", lambda *args, **kwargs: record)
        patch.setattr(activity.current, "path", str(root / "activity.log"))
        patch.setattr(activity.current, "verbose", False)
        patch.delenv("NO_COLOR", raising=False)
        patch.delenv("DFR_ACTIVITY", raising=False)
        patch.setattr("sys.stdin", None if stdin is None else _Stream(stdin == "terminal"))
        patch.setattr("sys.stdout", out)
        patch.setattr("sys.stderr", err)
        code = main([config, *words])
    return HostRun(int(code), out.buffer.getvalue(), err.buffer.getvalue())
