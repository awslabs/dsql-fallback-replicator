# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""``dfr setup stream`` and ``dfr setup teardown`` (§3.6, §3.18), each run under bash with the
stub aws of ``setup_harness``: the FAILED streams listed or deleted, the new stream waited for;
the teardown's plan making no delete call, its word in a terminal and ``TEARDOWN=yes`` without
one, the order with its waits, what is not there skipped, the clone deleted only when the
record says so (deletion protection off first, a final snapshot), the shared legacy role kept
without its flag, and every printed line pasting (H15, D34). Every aws call the scripts make is
an operation of the AWS CLI with those options (botocore's models)."""

from __future__ import annotations

import contextlib
import os
import pty
import re
import subprocess
import threading
from collections.abc import Iterator, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import output, setup_cmd, setup_forms, setup_names, teardown_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError
from dsql_fallback_replicator.runnable import SCRIPT_END, fetch_command, run_command

from . import setup_harness
from .runnable_checks import printed_problems, problems, rendered_problems
from .setup_harness import CREATED as MADE_AT
from .setup_harness import INSTANCE, KINESIS, SERVICE_CONFIG, Ran, bash_or_skip, clone_config, created_in_tz, \
    leaked_aws_lines, not_found, refused, run_script

NAMES = setup_names.names(clone_config())
STREAM = "wxyz2345abcd6789efgh0ijklm"
RDS_HOST = "app-fallback.abc.ap-northeast-2.rds.amazonaws.com"
ROLE = "ecommerce-host-role"
CDC_ROLE_ARN = "arn:aws:iam::111122223333:role/dfr-dsql-cdc"
NOT_A_STACK = ("echo 'An error occurred (ValidationError) when calling the DescribeStacks operation: Stack with "
               "id x does not exist' >&2; exit 254")


@contextlib.contextmanager
def stdin_of(typed: Optional[str]) -> Iterator[None]:
    """The scripts' standard input: a terminal on which ``typed`` is typed, a line at each question
    as a person types it (G04: what was typed before it is drained; None: /dev/null, no
    terminal). The harness runs bash with this process's standard input."""
    saved = os.dup(0)
    if typed is None:
        fd = os.open(os.devnull, os.O_RDONLY)
        closing = [fd]
    else:
        master, fd = pty.openpty()
        setup_harness.TYPING.append((master, typed))
        closing = [fd, master]
    os.dup2(fd, 0)
    try:
        yield
    finally:
        if typed is not None:
            setup_harness.TYPING.pop()
        os.dup2(saved, 0)
        os.close(saved)
        for number in closing:
            os.close(number)


def run(script: str, tmp_path: Path, cases: Sequence[str] = (), *, typed: Optional[str] = None,
        env: Optional[dict[str, str]] = None, name: str = "dfr-teardown.sh") -> Ran:
    with stdin_of(typed):
        return run_script(script, tmp_path, cases, env=env, name=name)


def flat(text: str) -> str:
    """Text as one line, read again, without its copy markers (they frame a block: R-A)."""
    return " ".join(" ".join(line for line in text.splitlines() if not output.is_copy_marker(line)).split())


def deletes(ran: Ran) -> list[str]:
    """The calls that change something."""
    return [c for c in ran.calls if re.search(r"^\S+ (delete-|modify-|create-|put-|update-)", c)]


def index(ran: Ran, start: str) -> int:
    return next(i for i, call in enumerate(ran.calls) if call.startswith(start))


def pastes(ran: Ran) -> None:
    """H15 and D34: every line pastes, and no answer of aws reached the output. The screen's
    command blocks too, as they run in the admin shell: a note that shares the next: line with a
    command read as one (R4; the review of K5)."""
    assert printed_problems(ran.out + ran.err) == [], ran.out + ran.err
    assert rendered_problems(ran.out + ran.err, here="admin shell") == [], ran.out + ran.err
    assert leaked_aws_lines(ran) == []


# ----------------------------------------------------------------------------- the AWS CLI models


_WAITERS = {("dsql", "stream-not-exists"): "get-stream", ("kinesis", "stream-not-exists"): "describe-stream",
            ("cloudformation", "stack-delete-complete"): "describe-stacks",
            ("rds", "db-instance-deleted"): "describe-db-instances",
            ("rds", "db-cluster-deleted"): "describe-db-clusters"}


def cli_problems(calls: Sequence[str]) -> list[str]:
    """Each call is an operation of its service, its options are the operation's parameters, and
    each wait is a waiter of the service (botocore's models, which the AWS CLI is built on)."""
    import botocore.session

    session = botocore.session.get_session()
    found = []
    for call in calls:
        words = call.split()
        service, operation = words[0], words[1]
        model = session.get_service_model(service)
        if operation == "wait":
            waiter = "".join(part.title() for part in words[2].split("-")).replace("Db", "DB")
            if waiter not in session.get_waiter_model(service).waiter_names:
                found.append(f"{call}: no waiter {waiter}")
            operation = _WAITERS[(service, words[2])]
        names = {n.lower(): n for n in model.operation_names}
        name = names.get(operation.replace("-", ""))
        if name is None:
            found.append(f"{call}: no operation {operation}")
            continue
        members = {m.lower() for m in model.operation_model(name).input_shape.members}
        flags = {w[2:].removeprefix("no-").replace("-", "") for w in words if w.startswith("--")}
        unknown = flags - members - {"region", "query", "output"}
        if unknown:
            found.append(f"{call}: {sorted(unknown)}")
    return found


# ----------------------------------------------------------------------------- dfr setup stream


def stream_script(cfg: Optional[ReplicatorConfig] = None, label: str = SERVICE_CONFIG) -> str:
    return setup_forms.render_stream(cfg or clone_config(), label, role=ROLE, instance_id=INSTANCE)


def listed(*rows: tuple[str, str, str]) -> str:
    lines = "".join(f"{s}\\t{status}\\t{created}\\n" for s, status, created in rows)
    return f"*\"dsql list-streams\"*) printf '{lines}';;"


def into(stream: str, role: str = CDC_ROLE_ARN, kinesis: str = KINESIS) -> str:
    return f"*\"dsql get-stream\"*\"--stream-identifier {stream} \"*targetDefinition*) printf '{kinesis}\\t{role}\\n';;"


CREATED = ("*\"dsql create-stream\"*) echo newstream1;;",
           # CREATING twice, then ACTIVE: the wait goes on until it is
           "*\"dsql get-stream\"*\"--query status\"*) n=$(cat polls 2>/dev/null || echo 0); echo $((n + 1)) > polls; "
           "if [ \"$n\" -lt 2 ]; then echo CREATING; else echo ACTIVE; fi;;")


def test_a_failed_stream_is_listed_with_its_delete_command_and_a_new_one_is_waited_for(tmp_path: Path) -> None:
    cases = [listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00"), ("old0", "DELETED", "2026-10-01T00:00:00+00:00")),
             into("old1"), *CREATED]
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    out = flat(ran.out)
    assert "! the CDC stream old1 FAILED; it stays until you delete it:" in out
    assert ("aws dsql delete-stream --cluster-identifier exampleclusterid0123456789 --stream-identifier old1 "
            "--region ap-northeast-2") in out.replace(" \\ ", " ")
    assert "cd ~/dfr-setup && DELETE_FAILED=yes ./dfr-run stream" in out
    assert not [c for c in ran.calls if "delete-stream" in c]
    [create] = [c for c in ran.calls if c.startswith("dsql create-stream")]
    assert f'"roleArn": "{CDC_ROLE_ARN}"' in create and f'"streamArn": "{KINESIS}"' in create
    assert len([c for c in ran.calls if "--query status" in c]) == 3          # CREATING, CREATING, ACTIVE
    assert ran.out.splitlines()[-1] == "CDC stream ready: newstream1"
    assert "✓ the CDC stream newstream1: created, ACTIVE; into dfr-cdc, with the role dfr-dsql-cdc" in out
    # Only once replication had started on the old stream (NS4): before the first start nothing else is.
    assert ("next: [host] if replication never started, nothing else is needed; if it "
            "had started on the old stream, accept the new one and load every table again (runbook, CDC stream "
            "FAILED): dfr admin checkpoint reset --all --to oldest --accept-stream-replaced then: [host] start "
            "replication: dfr start then: [host] load every table from DSQL: dfr admin resync --all") \
        in out.replace(" \\ ", " ")     # each asks: a block each
    assert "config set" not in out                  # the configuration names no CDC stream
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_delete_failed_deletes_the_failed_streams_and_waits_for_each(tmp_path: Path) -> None:
    cases = [listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")), into("old1"), *CREATED]
    ran = run(stream_script(), tmp_path, cases, env={"DELETE_FAILED": "yes"}, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert "✓ the FAILED CDC stream old1 deleted" in ran.out
    assert index(ran, "dsql delete-stream") < index(ran, "dsql wait stream-not-exists") < index(
        ran, "dsql create-stream")
    assert "DELETE_FAILED=yes" not in ran.out
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_delete_failed_takes_only_yes(tmp_path: Path) -> None:
    """The rule, not the value given (ADM-21), then the stop and next: with the run line."""
    ran = run(stream_script(), tmp_path, env={"DELETE_FAILED": "1"}, name="dfr-stream.sh")
    # The stop and next:, each a section of its own, one blank line apart (R-B), next: last.
    assert ran.code == 1 and ran.err.startswith("DELETE_FAILED takes only yes (or leave it out)\n\n"
                                                "stopped before anything was created")
    assert ran.out.startswith("dfr-stream.sh: a CDC stream of ")
    assert ran.err.endswith("\n\nnext: [admin shell] fix the error above, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run stream\n")
    assert ran.calls == []
    pastes(ran)


def test_a_live_stream_into_the_kinesis_stream_is_kept(tmp_path: Path) -> None:
    cases = [listed(("live1", "ACTIVE", "2026-11-01T00:00:00+00:00")), into("live1"),
             "*\"dsql get-stream\"*\"--query status\"*) echo ACTIVE;;"]
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert "· the CDC stream live1: there already, ACTIVE; into dfr-cdc\n" in ran.out
    assert deletes(ran) == []
    # What the operator can see: the host's error that the stream was replaced (ADM-20).
    assert ("next: [host] only if the replicator says the CDC stream was replaced, accept live1 and load every "
            "table again (runbook, CDC stream FAILED):") in flat(ran.out)
    assert ran.out.splitlines()[-1] == "CDC stream ready: live1"
    pastes(ran)


def _on_a_terminal(directory: Path, name: str) -> subprocess.CompletedProcess[str]:
    """``name`` run again in ``directory`` (run_script's stub and home) with fd 4 a terminal, as
    dfr-run hands it on (its own stderr: the live line's), stdout and stderr pipes as before."""
    master, slave = pty.openpty()
    drained = threading.Thread(target=lambda: _drain(master), daemon=True)
    drained.start()
    try:
        env = {**os.environ, "PATH": f"{directory / 'bin'}{os.pathsep}{os.environ['PATH']}",
               "HOME": str(directory / "home")}
        return subprocess.run([bash_or_skip(), "-c", 'exec 4>"$1"; exec bash "$2"', "-", os.ttyname(slave), name],
                              cwd=directory, capture_output=True, text=True, timeout=120, env=env)
    finally:
        os.close(slave)
        drained.join(5)
        os.close(master)


def _drain(fd: int) -> None:
    with contextlib.suppress(OSError):
        while os.read(fd, 4096):
            pass


@pytest.mark.parametrize("failed", [True, False], ids=["a FAILED one listed too", "the live one alone"])
def test_a_live_stream_is_kept_on_a_terminal_too(tmp_path: Path, failed: bool) -> None:
    """On a terminal (fd 4, where the live line goes) as without one: the live stream kept,
    nothing created, its own next:, the same screen. The live stream's name was LIVE, the
    helpers' live's (a live line shows), which say's live "" empties on a terminal (batch E's
    review): a FAILED one's step emptied it, and the script created a second stream into the same
    Kinesis stream (which the replicator then refuses: two deliver to it); alone, the wait's end
    emptied it, and its next: read as a new stream's (if replication had started on the old
    stream, accept the new one and load every table again)."""
    rows = [("old1", "FAILED", "2026-11-01T00:00:00+00:00")] if failed else []
    cases = [listed(*rows, ("live1", "ACTIVE", "2026-11-02T00:00:00+00:00")), *([into("old1")] if failed else []),
             into("live1"), *CREATED]
    piped = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    calls = (tmp_path / "calls").read_text()
    for made in ("calls", "answers", "polls"):
        (tmp_path / made).unlink()
    shown = _on_a_terminal(tmp_path, "dfr-stream.sh")
    assert (tmp_path / "calls").read_text() == calls and "create-stream" not in calls
    assert (shown.returncode, shown.stdout, shown.stderr) == (piped.code, piped.out, piped.err)
    assert piped.code == 0 and "· the CDC stream live1: there already, ACTIVE; into dfr-cdc\n" in piped.out
    assert "accept live1 and load every table again" in flat(piped.out)
    assert piped.out.splitlines()[-1] == "CDC stream ready: live1"


def test_a_configuration_that_names_the_old_stream_is_told_the_new_one(tmp_path: Path) -> None:
    """source.cdc_stream_id pins a stream (runbook, CDC stream FAILED, step 2): the new id goes
    there first, whether replication started or not (NS4)."""
    cfg = clone_config().with_cdc_stream("old1")
    cases = [listed(("old1", "FAILED", "2026-11-01T00:00:00+00:00")), into("old1"), *CREATED]
    ran = run(stream_script(cfg), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    out = flat(ran.out)
    assert ("next: [host] the configuration names the CDC stream old1: name this one first: dfr config set "
            "source.cdc_stream_id=newstream1 then: [host] if replication never started") in out
    pastes(ran)


def test_a_stream_into_another_kinesis_stream_is_not_this_deployments(tmp_path: Path) -> None:
    other = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/other"
    cases = [listed(("x1", "FAILED", "2026-11-01T00:00:00+00:00")), into("x1", "arn:aws:iam::1:role/other", other),
             *CREATED]
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert "x1" not in ran.out
    [create] = [c for c in ran.calls if c.startswith("dsql create-stream")]
    assert f"role/{NAMES.cdc_role}" in create                 # the deployment's role, not the other one's


def test_the_newest_stream_gives_the_role(tmp_path: Path) -> None:
    cases = [listed(("a", "FAILED", "2026-11-01T00:00:00+00:00"), ("b", "FAILED", "2026-11-20T00:00:00+00:00")),
             into("a", "arn:aws:iam::111122223333:role/older"), into("b", "arn:aws:iam::111122223333:role/newer"),
             *CREATED]
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert "role/newer" in next(c for c in ran.calls if c.startswith("dsql create-stream"))
    assert "with the role newer" in flat(ran.out)


@pytest.mark.parametrize(("cases", "role"), [
    ((), NAMES.cdc_role),
    ((f"*\"get-role --role-name {NAMES.cdc_role}\") {not_found('NoSuchEntity')};;",), "dfr-dsql-cdc"),
])
def test_without_a_stream_the_deployment_s_role_or_the_legacy_one(tmp_path: Path, cases: tuple[str, ...],
                                                                  role: str) -> None:
    ran = run(stream_script(), tmp_path, [listed(), *cases, *CREATED], name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert f"role/{role}\"" in next(c for c in ran.calls if c.startswith("dsql create-stream"))


def test_cdc_role_on_the_run_line_wins(tmp_path: Path) -> None:
    ran = run(stream_script(), tmp_path, [listed(), *CREATED], env={"CDC_ROLE": "mine"}, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    assert "role/mine\"" in next(c for c in ran.calls if c.startswith("dsql create-stream"))


def test_without_a_role_or_a_kinesis_stream_nothing_is_created(tmp_path: Path) -> None:
    no_role = [listed(), f"*\"iam get-role\"*) {not_found('NoSuchEntity')};;"]
    ran = run(stream_script(), tmp_path, no_role, name="dfr-stream.sh")
    assert ran.code == 1 and f"the CDC role {NAMES.cdc_role} is not there" in flat(ran.err)
    # The preparation's run line, not this script's, which would stop the same way (NS10).
    assert "next: [admin shell] run the preparation first, then this script again:" in flat(ran.err)
    # The stop names where it stopped, then next: last (the 2026-12-18 end).
    assert ran.err.endswith("this step changed nothing\n\nstopped at the CDC role: a step failed\n\n"
                            "next: [admin shell] run the preparation first, then this script again:\n"
                            "    cd ~/dfr-setup && ./dfr-run prepare\n")
    assert deletes(ran) == []
    pastes(ran)
    no_stream = f"*describe-stream-summary*) {not_found('ResourceNotFoundException')};;"
    ran = run(stream_script(), tmp_path / "k", [no_stream], name="dfr-stream.sh")
    assert ran.code == 1 and "the Kinesis stream dfr-cdc is not there" in flat(ran.err)
    assert "    cd ~/dfr-setup && ./dfr-run prepare\n" in ran.err
    assert deletes(ran) == []
    pastes(ran)


def test_an_error_that_is_no_answer_stops_the_stream_script(tmp_path: Path) -> None:
    ran = run(stream_script(), tmp_path, [f"*\"dsql list-streams\"*) {refused()};;"], name="dfr-stream.sh")
    assert ran.code == 1 and "AccessDenied" in ran.err and deletes(ran) == []
    # AWS's answer once, under the step that names what was asked about (ADM-04, F13).
    assert ran.err.startswith("  ✗ could not ask AWS about exampleclusterid0123456789 (this step changed\n"
                              "    nothing):\n    An error occurred (AccessDenied)")
    # AWS's answer once; the stop's cause names its code (G04: "AWS refused a call (<code>)").
    assert ran.err.count("An error occurred (AccessDenied)") == 1 and ran.err.count("AccessDenied") == 2
    assert ran.err.endswith("\n\nstopped before anything was created: AWS refused a call (AccessDenied)\n\n"
                            "next: [admin shell] fix the error above, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run stream\n")
    # The screen, stdout then stderr from the ✗ on: one blank line between sections, never two (R-B).
    assert "\n\n\n" not in ran.out + ran.err
    pastes(ran)


def test_expired_credentials_are_named_in_the_verdict(tmp_path: Path) -> None:
    """The admin shell's credentials expired (the 2026-12-07 hands-on test): the stop says so, and
    next: to renew them first (STYLE rule 9; NS8)."""
    expired = ("*\"dsql list-streams\"*) echo 'An error occurred (ExpiredTokenException) when calling the "
               "ListStreams operation: The security token included in the request is expired' >&2; exit 254;;")
    ran = run(stream_script(), tmp_path, [expired], name="dfr-stream.sh")
    assert ran.code == 1
    assert ran.err.endswith("\n\nstopped before anything was created: this shell's AWS credentials expired\n\n"
                            "next: [admin shell] renew this shell's AWS credentials, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run stream\n")
    pastes(ran)


def test_the_role_not_yet_in_dsql_is_retried(tmp_path: Path) -> None:
    cases = [listed(), "*\"dsql create-stream\"*) if [ -e tried ]; then echo s2; else touch tried; "
             "echo 'An error occurred (ValidationException): the IAM role cannot be assumed' >&2; exit 254; fi;;",
             "*\"dsql get-stream\"*\"--query status\"*) echo ACTIVE;;"]
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 0, ran.err
    # The preparation's step, word for word (ADM-02, X9).
    assert (f"· DSQL cannot use the role {NAMES.cdc_role} yet (IAM usually passes it on within a minute): "
            "retrying in 20s (1/9)") in flat(ran.out)
    assert ran.out.splitlines()[-1] == "CDC stream ready: s2"
    pastes(ran)


def test_a_create_stream_aws_refuses_is_the_step_s_cross_with_its_answer_under_it(tmp_path: Path) -> None:
    """Not the role not yet passed on: the step's ✗, AWS's answer once under it, then the verdict
    (ADM-04, F13; the review of K5)."""
    cases = [listed(), f'*"dsql create-stream"*) {refused("ValidationException")};;']
    ran = run(stream_script(), tmp_path, cases, name="dfr-stream.sh")
    assert ran.code == 1
    assert "  ✗ the CDC stream was not created:\n    An error occurred (ValidationException)" in ran.err, ran.err
    # AWS's answer once; the stop's cause names its code (G04: "AWS refused a call (<code>)").
    assert ran.err.count("An error occurred (ValidationException)") == 1 and ran.err.count("ValidationException") == 2
    assert ran.err.endswith("\n\nstopped at the CDC stream: AWS refused a call (ValidationException)\n\n"
                            "next: [admin shell] fix the error above, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run stream\n")
    assert "\n\n\n" not in ran.out + ran.err
    pastes(ran)


def test_verbose_shows_each_call_and_the_default_shows_none(tmp_path: Path) -> None:
    cases = [listed(), *CREATED]
    quiet = run(stream_script(), tmp_path / "q", cases, name="dfr-stream.sh")
    loud = run(stream_script(), tmp_path / "v", cases, env={"VERBOSE": "yes"}, name="dfr-stream.sh")
    assert "+ aws" not in quiet.out + quiet.err
    assert "+ aws dsql create-stream" in loud.err


# ----------------------------------------------------------------------------- dfr setup teardown


def record(**changes: Any) -> teardown_cmd.TeardownRecord:
    values: dict[str, Any] = dict(host_done_at=datetime(2026, 12, 4, 9, 12, tzinfo=timezone.utc), by="ssm-user",
                                  rolled_back=False, delete_clone=False, clone="app-fallback", original="app",
                                  region="ap-northeast-2", kinesis_stream_arn=KINESIS, cdc_stream_id=STREAM,
                                  instance_id=INSTANCE, role=ROLE, final_reports={"final-status.json": 2})
    values.update(changes)
    return teardown_cmd.TeardownRecord(**values)


def teardown_script(cfg: Optional[ReplicatorConfig] = None, label: str = SERVICE_CONFIG, **changes: Any) -> str:
    return setup_forms.render_teardown(cfg or clone_config(), label, record=record(**changes))


def streams_listed(*rows: tuple[str, str], at: Optional[str] = None) -> str:
    """list-streams' answer to the teardown: each (id, status) with its creationTime, as the AWS
    CLI v2 prints DSQL's epoch time (``created_in_tz``: UTC only under TZ=UTC), or ``at``."""
    lines = "".join(f"{stream}\\t{status}\\t%s\\n" for stream, status in rows)
    time = created_in_tz() if at is None else f"t='{at}'"
    times = " ".join(['"$t"'] * len(rows))
    return f"*\"dsql list-streams\"*) {time}; printf '{lines}' {times};;"


def tag_and_time(tag: str = "app", at: str = MADE_AT, status: str = "available", protected: str = "True") -> str:
    """The clone's creation time, its status, its deletion protection and its tag dfr:fallback-of,
    as _read_tag's describe call answers."""
    return f"*TagList*) printf '%s\\t%s\\t%s\\t%s\\n' '{at}' '{status}' '{protected}' '{tag}';;"


# An account where every deployment's resource is there, the legacy ones not; each made before the
# record's host part (setup_harness.CREATED, 2026-12-01, against host_done_at 2026-12-04).
ACCOUNT = (
    streams_listed((STREAM, "ACTIVE"), ("old", "DELETED")),
    f"*\"dsql get-stream\"*) echo {KINESIS};;",
    f"*describe-stacks*) {NOT_A_STACK};;",
    f"*\"--role-name dfr-dsql-cdc\") {not_found('NoSuchEntity')};;",
    f"*\"--role-name {ROLE} --policy-name dsql-fallback-replicator \"*) {not_found('NoSuchEntity')};;",
    f"*list-role-policies*) echo {NAMES.cdc_policy};;",
    "*DBClusterMembers*) echo app-fallback-1;;",
    "*group-name,Values*) echo sg-0abc1234;;",
    tag_and_time(),                             # the clone script's tag dfr:fallback-of=app (security review F2)
    f"*\"describe-db-cluster-parameter-groups --db-cluster-parameter-group-name dfr-fallback-target\"*) "
    f"{not_found('DBParameterGroupNotFound')};;",
)


def test_without_a_record_the_aws_part_is_refused_with_the_host_part() -> None:
    with pytest.raises(ReplicatorError) as caught:
        setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=None)
    err = caught.value
    assert err.what == "the host part of the teardown is not done" and err.exit_code == 2
    assert [c.text for c in err.commands] == ["dfr teardown"] and problems(err.commands) == []      # S4


def test_a_record_of_another_configuration_is_refused() -> None:
    other = "arn:aws:kinesis:ap-northeast-2:111122223333:stream/rehearsal"
    with pytest.raises(ReplicatorError, match="another configuration") as caught:
        setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(kinesis_stream_arn=other))
    assert caught.value.exit_code == 2


def test_dfr_setup_teardown_without_a_record_says_so_through_the_program(tmp_path: Path,
                                                                         monkeypatch: pytest.MonkeyPatch,
                                                                         capsys: pytest.CaptureFixture[str]) -> None:
    from dsql_fallback_replicator.cli import commands

    monkeypatch.setattr(commands, "load_config_from_args", lambda args: clone_config())
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    assert main([SERVICE_CONFIG, "setup", "teardown"]) == 2
    captured = capsys.readouterr()
    assert captured.out == "" and "the host part of the teardown is not done" in captured.err
    assert "    dfr teardown\n" in captured.err and "--yes" not in captured.err
    (tmp_path / teardown_cmd.TEARDOWN_RECORD).write_text(
        __import__("json").dumps(teardown_cmd.record_json(record())))
    assert main([SERVICE_CONFIG, "setup", "teardown"]) == 0
    assert capsys.readouterr().out.endswith(SCRIPT_END + "\n")
    assert main([SERVICE_CONFIG, "setup", "stream"]) == 0
    assert capsys.readouterr().out.endswith(SCRIPT_END + "\n")


def test_dfr_setup_alarms_is_no_form(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as caught:
        main([SERVICE_CONFIG, "setup", "alarms"])
    assert caught.value.code == 2 and "invalid choice: 'alarms'" in capsys.readouterr().err


@pytest.mark.parametrize("cfg", [clone_config(), clone_config("aurora-postgresql"),
                                 clone_config(platform="rds", host=RDS_HOST)], ids=["mysql", "postgresql", "rds"])
def test_no_form_names_an_alarm_and_each_fits_session_manager(cfg: ReplicatorConfig) -> None:
    """Each crosses Session Manager packed (setup_cmd._fits); the stream also plain, to an older
    client (setup_cmd.SSM_SAFE). The teardown is past SSM_SAFE plain since batch C, so it crosses
    packed only (test_setup_scripts' budgets)."""
    stream = stream_script(cfg)
    for script in (stream, setup_forms.render_teardown(cfg, SERVICE_CONFIG, record=record(
            delete_clone=True, clone="app-fallback"))):
        assert "alarm" not in script.lower() and "cloudwatch" not in script.lower()
        assert len(setup_cmd.packed(script)) < setup_cmd.SSM_LIMIT and script.endswith(SCRIPT_END + "\n")
    assert len(stream.encode()) <= setup_cmd.SSM_SAFE


def test_the_plan_makes_no_delete_call_and_without_a_terminal_needs_teardown_yes(tmp_path: Path) -> None:
    ran = run(teardown_script(), tmp_path, ACCOUNT)
    assert ran.code == 2, ran.err
    assert deletes(ran) == []
    out = ran.out
    # The title wraps at column 0: at indent 2 its next line read as a step (ADM-22). The record's
    # time goes down whole with who took the host part down: "by" never ends a line with the name
    # alone below it (V2-03). Then the account checked (decision 1), and the dry run, a section of
    # its own (R-B): every delete by its kind and exact name (G11-06), what stays (a clone kept on a
    # row of its own, then the original with the DSQL cluster: re-test Q-02), the groups a clone
    # that stays may use said so; what is not
    # there after them (in the log under dfr-run 6); the run line with TEARDOWN=yes.
    assert out == ("dfr-teardown.sh: the fallback of exampleclusterid0123456789 into\napp-fallback "
                   "(ap-northeast-2); host part done\n2026-12-04 09:12 UTC by ssm-user\n"
                   "this shell's AWS account: 111122223333 (the record's)\n\n"
                   "dry run: nothing changed (no terminal to ask in)\n"
                   f"  DSQL CDC stream  {STREAM}\n  Kinesis stream   dfr-cdc\n  CDC role         {NAMES.cdc_role}\n"
                   f"  host policy      {NAMES.host_policy}\n  host policy      {NAMES.target_policy}\n"
                   "  security group   dfr-fallback-db-app-fallback (if no database uses it)\n"
                   f"  parameter group  {NAMES.parameter_group} (if no database uses it)\n"
                   "  stays            the clone app-fallback\n"            # a row of its own (conventions §2)
                   "  stays            the original app, the DSQL cluster\n"
                   f"not there: the CloudFormation stack {NAMES.cfn_stack}\n\n"      # its kind (re-test Q-07)
                   "next: [admin shell] delete them in ap-northeast-2, account 111122223333:\n"
                   "    cd ~/dfr-setup && TEARDOWN=yes ./dfr-run teardown\n")
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_a_terminal_asks_for_the_word(tmp_path: Path) -> None:
    """The one word, asked in a terminal (G11-06); anything else cancels, said with what came,
    and gives the run line (G11-11)."""
    ran = run(teardown_script(), tmp_path / "no", ACCOUNT, typed="yes\n")
    assert ran.code == 0, ran.err
    assert "Type teardown to delete them (Enter cancels): " in ran.err
    assert ran.out.endswith('cancelled: nothing changed (got "yes", not teardown)\n\n'
                            "next: [admin shell] to go ahead after all, run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run teardown\n") and deletes(ran) == []
    ran = run(teardown_script(), tmp_path / "go", ACCOUNT, typed="teardown\n")
    assert ran.code == 0, ran.err
    assert "Type teardown to delete them (Enter cancels): " in ran.err
    assert deletes(ran) and "this run: 7 of 7 deleted; never there: the CloudFormation stack" in flat(ran.out)
    assert "stopped" not in ran.out + ran.err
    pastes(ran)


def test_teardown_yes_deletes_in_order_and_waits_for_each(tmp_path: Path) -> None:
    ran = run(teardown_script(), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    order = [index(ran, start) for start in (
        "dsql delete-stream", "dsql wait stream-not-exists", "kinesis delete-stream", "kinesis wait stream-not-exists",
        f"iam delete-role-policy --role-name {NAMES.cdc_role}", f"iam delete-role --role-name {NAMES.cdc_role}",
        f"iam delete-role-policy --role-name {ROLE} --policy-name {NAMES.host_policy}",
        f"iam delete-role-policy --role-name {ROLE} --policy-name {NAMES.target_policy}",
        "ec2 delete-security-group --group-id sg-0abc1234",
        f"rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name {NAMES.parameter_group}")]
    assert order == sorted(order)
    assert not [c for c in ran.calls if re.search(r"cloudwatch|alarm", c, re.I)]
    assert not [c for c in ran.calls if " app " in c + " " or c.endswith(" app")]      # the original: never
    assert not [c for c in ran.calls if "db-cluster --db-cluster-identifier app-fallback" in c and "delete" in c]
    # The end (G11-10): line 1, then what is now yours: the clone that stays, running, with its
    # protection on (what stays was in the preview: ADM-25, F25); the counts in the log.
    # Line 1 counts the deletes (decision A of the 2026-12-20 retest): the preview's 7.
    assert ran.out.splitlines()[-2:] == ["done: the fallback is taken down (7 deleted)",
                                         "  left  the clone app-fallback (running, deletion protection on)"]
    # The preview's rows deleted of those planned, the calls they took, what was never there (G11-10).
    assert (f"this run: 7 of 7 deleted; never there: the\n  CloudFormation stack {NAMES.cfn_stack}\n"
            in ran.out), ran.out
    # The clone stays protected: the command for the day it goes (ADM-07).
    assert ("· the clone app-fallback stays, with its deletion protection on; to delete it one day, turn that off "
            "first: aws rds modify-db-cluster --db-cluster-identifier app-fallback --no-deletion-protection "
            "--apply-immediately --region ap-northeast-2 done: the fallback is taken down (7 deleted)") in \
        flat(ran.out).replace(" \\ ", " ")
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_what_is_not_there_is_skipped(tmp_path: Path) -> None:
    gone = [f"*\"kinesis delete-stream\"*) {not_found('ResourceNotFoundException')};;",
            f"*\"iam delete-role --role-name {NAMES.cdc_role}\"*) {not_found('NoSuchEntity')};;"]
    ran = run(teardown_script(), tmp_path, [*gone, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert "· the Kinesis stream dfr-cdc: not there" in ran.out
    assert f"· the CDC role {NAMES.cdc_role}: not there" in ran.out
    assert "kinesis wait stream-not-exists" not in "\n".join(ran.calls)
    assert index(ran, "iam delete-role-policy --role-name " + ROLE) > index(ran, "iam delete-role --role-name")


def test_nothing_left_ends_at_once(tmp_path: Path) -> None:
    empty = ["*\"dsql list-streams\"*) ;;", f"*describe-stream-summary*) {not_found('ResourceNotFoundException')};;",
             f"*describe-stacks*) {NOT_A_STACK};;", f"*\"iam get-role\"*) {not_found('NoSuchEntity')};;",
             "*group-name,Values*) echo None;;",
             f"*parameter-groups*) {not_found('DBParameterGroupNotFound')};;", tag_and_time()]
    ran = run(teardown_script(), tmp_path, empty)
    assert ran.code == 0, ran.err
    # What is not there (in the log under dfr-run 6), then line 1 and what is left to you: the clone
    # the record keeps (G11-09; with a state file it is done:, test_teardown_screens).
    assert "\nnot there: the CDC stream, the Kinesis stream dfr-cdc, " in ran.out
    assert ran.out.splitlines()[-2:] == ["nothing to do: nothing of this fallback is left to delete",
                                         "  left  the clone app-fallback (running, deletion protection on)"]
    assert deletes(ran) == [] and "would delete" not in ran.out
    pastes(ran)


def test_an_error_that_is_no_answer_deletes_nothing(tmp_path: Path) -> None:
    ran = run(teardown_script(), tmp_path, [f"*\"iam get-role\"*) {refused()};;", *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 1 and "AccessDenied" in ran.err and deletes(ran) == []
    assert f"✗ could not ask AWS about {NAMES.cdc_role} (this step changed nothing):" in flat(ran.err)
    # The stop and why, then next: last (the 2026-12-18 end).
    assert ran.err.endswith("\n\nstopped before any delete: AWS refused a call (AccessDenied)\n\n"
                            "next: [admin shell] fix the error above, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run teardown\n")
    assert "\n\n\n" not in ran.out + ran.err
    pastes(ran)


def test_a_failed_lookup_of_the_security_group_names_it(tmp_path: Path) -> None:
    """get's ✗ names what it asked about: the security group too, whose call has no name after a
    --…-name (WHAT; E18, ADM-04, the review of K5). Nothing is deleted."""
    ran = run(teardown_script(), tmp_path, [f"*group-name,Values*) {refused()};;", *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 1 and deletes(ran) == []
    assert ("✗ could not ask AWS about the security group dfr-fallback-db-app-fallback (this step changed "
            "nothing):") in flat(ran.err), ran.err
    assert flat(ran.err).endswith(" stopped before any delete: AWS refused a call (AccessDenied) next: [admin shell]"
                                  " fix the error above, then run it again: cd ~/dfr-setup && ./dfr-run teardown")
    pastes(ran)


def test_a_failed_delete_stops_and_says_to_run_again(tmp_path: Path) -> None:
    ran = run(teardown_script(), tmp_path, [f"*\"kinesis delete-stream\"*) {refused()};;", *ACCOUNT],
              env={"TEARDOWN": "yes"})
    assert ran.code == 1
    # AWS's answer once, folded under the step; the verdict says the rest once (F13).
    assert ran.err.startswith("  ✗ the Kinesis stream dfr-cdc was not deleted:\n    An error occurred (AccessDenied)")
    # AWS's answer once; the stop's cause names its code (G04: "AWS refused a call (<code>)").
    assert ran.err.count("An error occurred (AccessDenied)") == 1 and ran.err.count("AccessDenied") == 2
    # Line 1 names the kind (G11-07), then the planned rows deleted and the rest, each by name.
    assert ran.err.endswith("\n\nstopped at the Kinesis stream: AWS refused a call (AccessDenied)\n"
                            "  done   1 of 7 deleted\n"
                            "  to do  Kinesis stream dfr-cdc\n"                 # one row each (G11-07)
                            f"  to do  CDC role {NAMES.cdc_role}\n"
                            f"  to do  host policy {NAMES.host_policy}\n"
                            f"  to do  host policy {NAMES.target_policy}\n"
                            "  to do  security group dfr-fallback-db-app-fallback\n"
                            f"  to do  parameter group {NAMES.parameter_group}\n\n"
                            "next: [admin shell] fix the error above, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run teardown\n")
    assert "\n\n\n" not in ran.out + ran.err
    assert "iam delete-role" not in "\n".join(ran.calls)
    pastes(ran)


IN_USE = ("*\"ec2 delete-security-group\"*) echo 'An error occurred (DependencyViolation) when calling the "
          "DeleteSecurityGroup operation: resource sg-0abc1234 has a dependent object' >&2; exit 254;;",
          "*\"rds delete-db-cluster-parameter-group\"*) echo 'An error occurred (InvalidDBParameterGroupState) "
          "when calling the DeleteDBClusterParameterGroup operation: One or more database instances are still "
          "members of this parameter group dfr-x, so the group cannot be deleted' >&2; exit 254;;")


def test_after_a_rollback_the_groups_the_clone_uses_are_kept_and_the_teardown_is_done(tmp_path: Path) -> None:
    """The clone that stays uses its security group and parameter group: AWS refuses their delete.
    They are kept, with their command for later, and the teardown is done all the same."""
    ran = run(teardown_script(rolled_back=True), tmp_path, [*IN_USE, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    out = flat(ran.out).replace(" \\ ", " ")
    assert ("· the security group dfr-fallback-db-app-fallback (sg-0abc1234) is in use by a database: kept; once "
            "nothing uses it: aws ec2 delete-security-group --group-id sg-0abc1234 --region ap-northeast-2") in out
    assert (f"· the parameter group {NAMES.parameter_group} is in use by a database: kept; once nothing uses it: "
            f"aws rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name {NAMES.parameter_group} "
            "--region ap-northeast-2") in out
    # After a rollback the clone is the database the application uses: no command that turns its
    # protection off (the review of K5). The groups it uses are left rows (G11-09).
    assert ran.out.splitlines()[-4:] == [
        # What was deleted: the 2 groups in use are kept, each a left row (decision A counts deletes).
        "done: the fallback is taken down (5 deleted)", "  left  the clone app-fallback (running)",
        "  left  security group dfr-fallback-db-app-fallback (in use by a database)",
        f"  left  parameter group {NAMES.parameter_group} (in use by a database)"]
    # The kept ones before what was never there, so that ", 2 kept" is no name of it.
    assert "this run: 5 of 7 deleted, 2 kept; never there: the\n" in ran.out, ran.out
    assert "needs you" not in ran.out and "stopped short" not in ran.out
    assert index(ran, "ec2 delete-security-group") < index(ran, "rds delete-db-cluster-parameter-group")
    pastes(ran)


def test_after_a_rollback_no_command_turns_the_clone_s_protection_off(tmp_path: Path) -> None:
    """After a rollback the clone is the database the application uses: the teardown that keeps
    it must not print the command that turns its deletion protection off, which someone who
    pastes each indented line would run (the review of K5)."""
    script = setup_forms.render_teardown(clone_config(), SERVICE_CONFIG, record=record(rolled_back=True))
    ran = run(script, tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert "no-deletion-protection" not in ran.out + ran.err
    assert "deletion protection on" not in ran.out + ran.err
    assert not [c for c in ran.calls if "modify-db" in c]
    pastes(ran)


@pytest.mark.parametrize("delete_clone", [False, True])
def test_a_clone_not_tagged_as_ours_gets_no_command_that_unprotects_it(tmp_path: Path, delete_clone: bool) -> None:
    """A clone tagged as another original's fallback is not this deployment's: kept, and no
    command to turn its protection off, whether the record kept it (its tag is read with the
    protection) or asked to delete it (the plan read the tag: CLONE_WHY)."""
    ran = run(teardown_script(delete_clone=delete_clone), tmp_path, [tag_and_time("other"), *ACCOUNT],
              env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert "no-deletion-protection" not in ran.out + ran.err
    assert "deletion protection on" not in ran.out + ran.err
    assert not [c for c in ran.calls if "modify-db" in c or "delete-db-cluster " in c]
    assert ("is kept: it is not tagged dfr:fallback-of=app" in flat(ran.out)) is delete_clone
    # Left to you as it is, running: nothing about its protection (G11-09).
    assert "  left  the clone app-fallback (running)\n" in ran.out
    pastes(ran)


def test_a_role_with_something_still_attached_is_left_to_the_operator(tmp_path: Path) -> None:
    conflict = [f"*\"iam delete-role --role-name {NAMES.cdc_role}\"*) echo 'An error occurred (DeleteConflict) when "
                "calling the DeleteRole operation: Cannot delete entity, must detach all policies first.' >&2; "
                "exit 254;;"]
    ran = run(teardown_script(), tmp_path, [*conflict, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 1, ran.out
    out = flat(ran.out).replace(" \\ ", " ")
    # The step says which item; the item says how to find what is attached, then the delete (ADM-24).
    # dfr puts only inline policies on it, which the teardown deleted: what is left is not its
    # own; each command names the Region, as every other the scripts print (the review of K5).
    assert (f"! the CDC role {NAMES.cdc_role} is kept, since something dfr did not put there is still attached "
            "to it: item 1 at the end") in out
    # The item in the log, at its end: the two listings one block to copy, between copy markers
    # (the packed transport's extra 5), the first with --no-cli-pager, so that it does not wait in
    # less for keys and take the second as them (the asking-last rule); the delete a block of its
    # own under then:, once the person detached what they show (pasted with them, it ran at once:
    # DeleteConflict).
    assert "stopped short" not in ran.out + ran.err
    assert ran.out.endswith(
        f"  1. the CDC role {NAMES.cdc_role} is kept, since something dfr did not\n"
        "     put there is still attached to it\n"
        "     → see what is still attached, and detach it:\n"
        f"{output.copy_marker(4, indent=2)}\n"
        f"    aws iam list-attached-role-policies --role-name {NAMES.cdc_role} \\\n"
        "      --region ap-northeast-2 --no-cli-pager\n"
        f"    aws iam list-role-policies --role-name {NAMES.cdc_role} --region \\\n"
        "      ap-northeast-2\n"
        f"{output.copy_marker(None, indent=2)}\n"
        "     then: once nothing is attached, delete the role:\n"
        f"{output.copy_marker(2, indent=2)}\n"
        f"    aws iam delete-role --role-name {NAMES.cdc_role} --region \\\n"
        "      ap-northeast-2\n"
        f"{output.copy_marker(None, indent=2)}\n")
    assert index(ran, "ec2 delete-security-group") > index(ran, "iam delete-role --role-name")   # the rest goes on
    # The end, a stop in end's form (conventions §6, G11-07): where and why on line 1, the rows
    # deleted and the role to do, one next: with the run line (the commands are in the log).
    assert ran.err.endswith("\nstopped at the CDC role: something dfr did not put there is attached to it\n"
                            "  done   6 of 7 deleted\n"
                            f"  to do  CDC role {NAMES.cdc_role}\n\n"
                            "next: [admin shell] detach what is attached to it, then run it again:\n"
                            "    cd ~/dfr-setup && ./dfr-run teardown\n"), ran.err
    pastes(ran)


def test_the_legacy_host_policy_goes_only_when_it_names_this_stream(tmp_path: Path) -> None:
    """Every deployment on a shared host role wrote the one legacy name: another stream's is kept."""
    legacy = "*\"--policy-name dsql-fallback-replicator --query PolicyDocument\"*) echo '{\"Resource\": \"%s\"}';;"
    ours = run(teardown_script(), tmp_path / "ours", [legacy % KINESIS, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ours.code == 0, ours.err
    assert f"iam delete-role-policy --role-name {ROLE} --policy-name dsql-fallback-replicator" in ours.calls
    other = legacy % (KINESIS + "-2")                   # a stream whose name starts with this one's
    theirs = run(teardown_script(), tmp_path / "theirs", [other, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert theirs.code == 0, theirs.err
    assert f"iam delete-role-policy --role-name {ROLE} --policy-name dsql-fallback-replicator" not in theirs.calls
    assert "kept: dsql-fallback-replicator (the host's, another stream's)" in flat(theirs.out)
    pastes(theirs)
    assert cli_problems(ours.calls) == []


def test_the_clone_goes_only_when_the_record_says_so(tmp_path: Path) -> None:
    kept = run(teardown_script(), tmp_path / "kept", ACCOUNT, env={"TEARDOWN": "yes"})
    assert not [c for c in kept.calls if "modify-db" in c or "delete-db-instance" in c or "delete-db-cluster " in c]
    after = run(teardown_script(rolled_back=True), tmp_path / "rolled", ACCOUNT, env={"TEARDOWN": "yes"})
    assert not [c for c in after.calls if "modify-db" in c or "delete-db-cluster " in c]
    ran = run(teardown_script(delete_clone=True), tmp_path / "gone", ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    # The preview's rows (G11-05): the clone with what the run does first, its final snapshot.
    assert "  clone            app-fallback (deletion protection off first)\n" in ran.out
    assert "  final snapshot   app-fallback-dfr-final-" in ran.out
    assert "  stays            the original app, the DSQL cluster\n" in ran.out
    order = [index(ran, start) for start in (
        "rds modify-db-cluster --db-cluster-identifier app-fallback --no-deletion-protection",
        "rds delete-db-instance --db-instance-identifier app-fallback-1", "rds wait db-instance-deleted",
        "rds delete-db-cluster --db-cluster-identifier app-fallback", "rds wait db-cluster-deleted",
        "ec2 delete-security-group")]
    assert order == sorted(order)
    snapshot = re.search(r"--final-db-snapshot-identifier (app-fallback-dfr-final-\d{8}) ",
                         ran.calls[index(ran, "rds delete-db-cluster ")])
    assert snapshot is not None
    # The snapshot it keeps by the name the delete gave it: in the preview, the step and the end.
    assert f"  final snapshot   {snapshot[1]} (kept, billed)\n" in ran.out
    assert f"✓ the clone app-fallback deleted, final snapshot {snapshot[1]}" in flat(ran.out)
    assert ran.out.endswith(f"done: the fallback is taken down (8 deleted)\n  left  final snapshot {snapshot[1]} (billed)\n")
    pastes(ran)
    assert cli_problems(ran.calls) == []


# Before the clone (S15, D38): what the preparation made is there; the clone, its security group and
# a CDC stream id the host recorded are not.
NO_CLONE = (f"*\"describe-db-clusters --db-cluster-identifier app-fallback --region\"*) "
            f"{not_found('DBClusterNotFoundFault')};;",
            "*group-name,Values*) echo None;;")


def test_a_teardown_before_the_clone_takes_the_preparation_down(tmp_path: Path) -> None:
    """The record of a host part before the clone (teardown_cmd): no CDC stream id, no final
    reports, the clone the configuration plans and kept. The 2026-12-07 hands-on test had no way
    to take the preparation down: now it goes as after a clone, and no clone is left to you."""
    script = teardown_script(cdc_stream_id=None, final_reports={})
    plan = run(script, tmp_path / "plan", [*NO_CLONE, *ACCOUNT])
    assert plan.code == 2, plan.err
    assert deletes(plan) == []
    # No clone stays, so the group goes without a condition (G11-05); what is not there is named.
    assert f"  parameter group  {NAMES.parameter_group}\n  stays            the original app, the DSQL cluster\n" \
        in plan.out
    assert "security group" not in plan.out.split("not there:")[0]
    assert "the clone app-fallback" in flat(plan.out).split("not there:")[1].split("next:")[0]
    pastes(plan)
    ran = run(script, tmp_path / "go", [*NO_CLONE, *ACCOUNT], env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.out + ran.err
    calls = "\n".join(ran.calls)
    assert f"dsql delete-stream --cluster-identifier exampleclusterid0123456789 --region ap-northeast-2 " \
           f"--stream-identifier {STREAM}" in calls
    assert f"rds delete-db-cluster-parameter-group --db-cluster-parameter-group-name {NAMES.parameter_group}" in calls
    # The clone is read once, its protection with its tag and its time; nothing changes it.
    assert "ec2 delete-security-group" not in calls
    assert len([c for c in ran.calls if "describe-db-clusters --db-cluster-identifier app-fallback " in c]) == 1
    assert not [c for c in ran.calls if "modify-db" in c or "delete-db-cluster " in c or "delete-db-instance" in c]
    # No clone is left to you, and no final snapshot (G11-09).
    assert ran.out.endswith(f"this run: 6 of 6 deleted; never there: the\n  CloudFormation stack"
                            f" {NAMES.cfn_stack}, the clone app-fallback, the\n"
                            "  security group dfr-fallback-db-app-fallback\n\ndone: the fallback is taken down (6 deleted)\n")
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_an_rds_instance_clone_is_deleted_with_a_final_snapshot(tmp_path: Path) -> None:
    cfg = clone_config(platform="rds", host=RDS_HOST)
    ran = run(teardown_script(cfg, delete_clone=True), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert index(ran, "rds modify-db-instance --db-instance-identifier app-fallback --no-deletion-protection") < \
        index(ran, "rds delete-db-instance --db-instance-identifier app-fallback --final-db-snapshot-identifier") < \
        index(ran, "rds wait db-instance-deleted --db-instance-identifier app-fallback")
    assert "delete-db-cluster" not in "\n".join(ran.calls)
    assert f"rds delete-db-parameter-group --db-parameter-group-name {NAMES.parameter_group}" in "\n".join(ran.calls)
    pastes(ran)
    assert cli_problems(ran.calls) == []


def test_a_postgresql_target_has_no_parameter_group(tmp_path: Path) -> None:
    ran = run(teardown_script(clone_config("aurora-postgresql")), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert "parameter-group" not in "\n".join(ran.calls) and "parameter group" not in ran.out


def test_the_shared_legacy_role_goes_only_with_its_flag(tmp_path: Path) -> None:
    legacy = [f"*\"--role-name dfr-dsql-cdc --policy-name {setup_names.LEGACY.cdc_policy} --query\"*) echo {KINESIS};;",
              "*\"list-role-policies --role-name dfr-dsql-cdc \"*) printf 'dfr-dsql-cdc-kinesis\\tother\\n';;",
              *[case for case in ACCOUNT if "--role-name dfr-dsql-cdc\")" not in case]]
    ran = run(teardown_script(), tmp_path / "kept", legacy, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    # The plan's row says "of", "role" with its name (re-test Q-09 and Q-08; its review, C3), and
    # each step says whose policy it deletes: the same name is on both roles (S-1).
    assert (f"  CDC policies     {NAMES.cdc_policy} dfr-dsql-cdc-kinesis of the\n"
            "                   shared role dfr-dsql-cdc (the role stays)\n") in ran.out
    assert (f"  ✓ the CDC role's policy {NAMES.cdc_policy} deleted\n  ✓ the CDC role {NAMES.cdc_role} deleted\n"
            f"  ✓ the shared role's policy {NAMES.cdc_policy} deleted\n"
            "  ✓ the shared role's policy dfr-dsql-cdc-kinesis deleted\n") in ran.out
    assert "iam delete-role --role-name dfr-dsql-cdc" not in ran.calls
    assert f"iam delete-role-policy --role-name dfr-dsql-cdc --policy-name {NAMES.cdc_policy}" in ran.calls
    assert "iam delete-role-policy --role-name dfr-dsql-cdc --policy-name dfr-dsql-cdc-kinesis" in ran.calls
    assert "· the shared role dfr-dsql-cdc stays: other deployments may use it; to delete it too:" in flat(ran.out)
    assert "    cd ~/dfr-setup && DELETE_LEGACY_ROLE=yes ./dfr-run teardown\n" in ran.out
    ran = run(teardown_script(), tmp_path / "gone", legacy, env={"TEARDOWN": "yes", "DELETE_LEGACY_ROLE": "yes"})
    assert ran.code == 0, ran.err
    assert "iam delete-role-policy --role-name dfr-dsql-cdc --policy-name other" in ran.calls
    assert index(ran, "iam delete-role-policy --role-name dfr-dsql-cdc --policy-name other") < \
        ran.calls.index("iam delete-role --role-name dfr-dsql-cdc")
    pastes(ran)
    # One that fails: the step names the policy it stopped on, line 1 the kind (G11-07), the to-do
    # row the role, which is not deleted.
    denied = ["*\"delete-role-policy --role-name dfr-dsql-cdc --policy-name other\"*) echo 'An error occurred "
              "(AccessDenied) when calling the DeleteRolePolicy operation: no' >&2; exit 254;;", *legacy]
    ran = run(teardown_script(), tmp_path / "denied", denied, env={"TEARDOWN": "yes", "DELETE_LEGACY_ROLE": "yes"})
    assert ran.code == 1, ran.err
    assert "  ✗ the shared role's policy other was not deleted:\n" in ran.err
    assert ("\n\nstopped at the shared role: AWS refused a call (AccessDenied)\n  done   3 of 8 deleted\n"
            f"  to do  shared role dfr-dsql-cdc\n  to do  host policy {NAMES.host_policy}\n") in ran.err
    assert "iam delete-role --role-name dfr-dsql-cdc" not in ran.calls


def test_a_stack_of_this_fallback_is_deleted_and_another_one_kept(tmp_path: Path) -> None:
    stacks = [f"*\"describe-stacks --stack-name {NAMES.cfn_stack} \"*) echo {KINESIS};;",
              "*\"describe-stacks --stack-name dfr-setup \"*) echo arn:aws:kinesis:ap-northeast-2:1:stream/other;;",
              *ACCOUNT]
    ran = run(teardown_script(), tmp_path, stacks, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    assert f"  CloudFormation   {NAMES.cfn_stack} and what it made\n" in ran.out
    assert "kept: dfr-setup (CloudFormation, another stream's)" in ran.out
    assert index(ran, "dsql wait stream-not-exists") < index(ran, "cloudformation delete-stack") < \
        index(ran, "cloudformation wait stack-delete-complete") < index(ran, "kinesis delete-stream")
    assert "--stack-name dfr-setup " not in " ".join(c + " " for c in deletes(ran))
    assert cli_problems(ran.calls) == []


def test_a_host_role_not_recorded_is_left_to_the_operator(tmp_path: Path) -> None:
    """The host's role not recorded: its policies are a preview row of one line (G11-06), the rest
    is deleted, and the end is a stop in end's form (conventions §6): line 1 says where and why,
    the rows deleted and the host's policies to do, next: with the run line, whose placeholder is
    quoted as guard's (pasted as it is, it is refused again, no redirection). The state file stays,
    so that the run again finishes this teardown and names its snapshot (G11-09)."""
    ran = run(teardown_script(role=None), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1
    assert "\n  host policies    not deleted: the host's role was not recorded\n" in ran.out
    assert ("! the host's policies are not deleted: the host's role was not recorded; set REPLICATOR_ROLE=<role> "
            "before ./dfr-run, then run it again") in flat(ran.out)
    assert "it skips what is gone" not in ran.out + ran.err and "stopped short" not in ran.out
    assert ran.err.endswith("\nstopped at the host policies: the host's role was not recorded\n"
                            "  done   5 of 5 deleted\n  to do  host policies of the host's role\n\n"
                            "next: [admin shell] fill in REPLICATOR_ROLE, then run it again:\n"
                            f"{output.copy_marker(2, indent=2)}\n"
                            f"    cd ~/dfr-setup && REPLICATOR_ROLE='{setup_forms.ROLE_NAME_PLACEHOLDER}' \\\n"
                            "      ./dfr-run teardown\n"
                            f"{output.copy_marker(None, indent=2)}\n"), ran.err
    assert "done: the fallback is taken down" not in ran.out and (tmp_path / "dfr-teardown.state").exists()
    assert not [c for c in ran.calls if "<" in c]
    # pastes, but for the run line's placeholder, to fill in as its next: says (guard's).
    assert printed_problems(ran.out + ran.err) == [] and leaked_aws_lines(ran) == [], ran.out + ran.err
    assert [problem for problem in rendered_problems(ran.out + ran.err, here="admin shell")
            if not problem.endswith(f" leaves {setup_forms.ROLE_NAME_PLACEHOLDER} to fill in")] == [], ran.err
    ran = run(teardown_script(role=None), tmp_path / "given", ACCOUNT, env={"TEARDOWN": "yes", "REPLICATOR_ROLE": ROLE})
    assert ran.code == 0 and f"iam delete-role-policy --role-name {ROLE} --policy-name {NAMES.host_policy}" in ran.calls


def test_every_stream_into_the_kinesis_stream_goes_and_others_stay(tmp_path: Path) -> None:
    cases = [streams_listed((STREAM, "ACTIVE"), ("more", "FAILED"), ("else", "ACTIVE")),
             "*\"dsql get-stream\"*\"--stream-identifier else \"*) echo arn:aws:kinesis:ap-northeast-2:1:stream/x;;",
             *ACCOUNT]
    ran = run(teardown_script(), tmp_path, cases, env={"TEARDOWN": "yes"})
    assert ran.code == 0, ran.err
    removed = [c.split("--stream-identifier ")[1] for c in ran.calls if c.startswith("dsql delete-stream")]
    assert removed == [STREAM, "more"]


def test_a_rehearsal_names_its_own_scripts(tmp_path: Path) -> None:
    label = "/etc/dsql-fallback-replicator/rehearsal.yaml"
    script = teardown_script(label=label)
    assert "TEARDOWN=yes" in script and "DELETE_LEGACY_ROLE=yes" in script
    assert "./dfr-run teardown-rehearsal" in script and "./dfr-run stream-rehearsal" in stream_script(label=label)


def test_the_values_view_pastes(tmp_path: Path) -> None:
    """dfr-run shows the lines from REGION= to the first if or exec (its awk): they fit 76
    columns too (H15)."""
    for script in (stream_script(), teardown_script(delete_clone=True)):
        lines = script.splitlines()
        start = next(i for i, line in enumerate(lines) if line.startswith("REGION="))
        end = next(i for i in range(start, len(lines)) if lines[i].startswith(("if ", "exec ")))
        view = "\n".join(lines[start:end + 1])
        assert printed_problems(view) == [], view


def test_the_form_s_commands_are_fetchable() -> None:
    for form in ("stream", "teardown"):
        assert problems([fetch_command(form), run_command(form)], here="admin shell") == []


@pytest.mark.parametrize("canary", ["unchecked", "failed"])
def test_a_canary_the_host_part_did_not_drop_is_named_before_the_host_s_policies_go(
        tmp_path: Path, canary: str) -> None:
    """The host part finished without dropping the DSQL canary (F2), and the host's policies, which
    the AWS part deletes, are what it drops it with (the review of 2026-12-08, R2-1): the preview
    says so in one ! row, its last, that names where to run it (dfr teardown on the host, which
    rewrites the record): nothing else above the question, and no second command beside the dry
    run's next: (conventions §4). Run anyway, everything else goes, and the end is done with the
    canary's ! row and the left rows, then one next: on the host, the runbook's entry (m); the
    statements and the check-twice rule are in the log only (G11-12), exit 1."""
    script = teardown_script(canary=canary)
    asked = run(script, tmp_path, ACCOUNT)
    assert CANARY_ROW in asked.out.splitlines(), asked.out
    assert "\n    dfr teardown\n" not in asked.out and "first, [host]" not in asked.out
    # After line 1 and the rows, before next: (G11-05's dry run).
    assert asked.out.index("dry run: nothing changed") < asked.out.index(CANARY_ROW) < asked.out.index("next:")
    assert asked.out.index("  stays            the original app") < asked.out.index(CANARY_ROW)
    assert deletes(asked) == []
    assert rendered_problems(asked.out, strict_width=True, tolerate=(), script=True) == [], asked.out
    ran = run(script, tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1, ran.out
    assert ran.out.endswith(CANARY_ITEM + CANARY_END), ran.out
    assert "stopped" not in ran.out + ran.err
    assert "! the DSQL canary dfr._dfr_canary may be left" in ran.out
    # The preview's row first, then the deletes, then the canary's step once the policies are gone.
    assert ran.out.index(CANARY_ROW) < \
        ran.out.index("✓ the host's policy dsql-fallback-replicator-target-c3611d53 deleted") < \
        ran.out.index("! the DSQL canary dfr._dfr_canary may be left")
    assert rendered_problems(ran.out, strict_width=True, tolerate=(), script=True) == [], ran.out
    for dropped in ("dropped", None):
        assert "canary" not in teardown_script(canary=dropped).split("\nWHERE=\"before any delete\"", 1)[1]


# The item a canary the host part did not drop leaves, once the host's policies are gone: what a
# DSQL admin role runs, the first statement saying whether another replicator on the cluster still
# writes it (they share it), as the host part's own drop watches for one: it keeps that one
# (admin_meta._watch_canary), and so does the DSQL admin role (the review of 2026-12-08,
# R2-1-SHARED-CANARY-DROP). Twice, the canary interval (10s) and the watch's margin apart.
CANARY_ITEM = """\
  1. the DSQL canary dfr._dfr_canary may be left: the host part did not drop
     it, and the host's policies are gone
     → as admin in DSQL, run the first statement twice, 15s apart: if
       written_at changed, another replicator on this cluster writes it, so
       keep it; else run the others, each on its own (the last only if
       nothing else is in dfr):
    SELECT written_at FROM dfr._dfr_canary;
    DROP TABLE dfr._dfr_canary;
    DROP SCHEMA dfr;
"""
# The preview's ! row of a canary the host part did not drop, while the host's policies are there.
CANARY_ROW = "  ! the DSQL canary is not dropped: run dfr teardown on the host first"
# The end once everything else is deleted (the record keeps the clone): done, the canary's ! row,
# the left rows, then next: on the host with the runbook's entry (m) (G11-12's variant).
CANARY_NEXT = "\nnext: [host] read what to do with the DSQL canary:\n    dfr help m\n"
CANARY_END = ("\ndone: the fallback is taken down (7 deleted)\n  ! the host part did not drop the DSQL canary\n"
              "  left  the clone app-fallback (running, deletion protection on)\n" + CANARY_NEXT)
# The host's policies deleted by a run before this one (or by hand): the rest is still there.
POLICIES_GONE = (f"*\"get-role-policy --role-name {ROLE} --policy-name dsql-fallback-replicator-\"*) "
                 f"{not_found('NoSuchEntity')};;", *ACCOUNT)


@pytest.mark.parametrize("canary", ["unchecked", "failed"])
def test_a_run_after_the_host_s_policies_went_leaves_the_canary_to_the_dsql_admin_role(
        tmp_path: Path, canary: str) -> None:
    """Run again after the host's policies went (a run that stopped short, policies removed by
    hand), the script sent the operator to the host part first, which can no longer reach DSQL
    and so keeps the record as it is; and with the policies not deleted by this run, it named no
    item and ended teardown done (the review of 2026-12-08, R2-1-SECOND-AWS-RUN). Now the host part
    comes first only while the policies are there, and the item is the DSQL admin role's whether
    this run deleted them or not; with nothing else left too (the plan empty)."""
    script = teardown_script(canary=canary)
    asked = run(script, tmp_path / "asked", POLICIES_GONE)
    assert asked.code == 2 and deletes(asked) == [], asked.out
    assert "\nnot there: the CloudFormation stack dfr-setup-c3611d53, the host's policies\n" in asked.out
    assert CANARY_ROW not in asked.out and "dfr teardown\n" not in asked.out, asked.out
    ran = run(script, tmp_path / "ran", POLICIES_GONE, env={"TEARDOWN": "yes"})
    # The host's policies were not there to plan: the 5 the preview would delete are deleted.
    assert ran.code == 1 and ran.out.endswith(CANARY_ITEM + CANARY_END.replace("(7 deleted)", "(5 deleted)")), ran.out
    assert not any("delete-role-policy --role-name ecommerce-host-role" in c for c in ran.calls)
    assert CANARY_ROW not in ran.out
    assert rendered_problems(asked.out + ran.out, strict_width=True, tolerate=(), script=True) == [], ran.out
    nothing = ("*\"dsql list-streams\"*) printf 'old\\tDELETED\\n';;", f"*describe-stacks*) {NOT_A_STACK};;",
               f"*describe-stream-summary*) {not_found('ResourceNotFoundException')};;",
               f"*\"--role-name\"*) {not_found('NoSuchEntity')};;", "*group-name,Values*) echo None;;",
               f"*parameter-group*) {not_found('DBParameterGroupNotFound')};;",
               f"*describe-db-clusters*) {not_found('DBClusterNotFoundFault')};;")
    empty = run(script, tmp_path / "empty", nothing)
    assert empty.code == 1 and deletes(empty) == [], empty.out
    assert "\nnot there: the CDC stream, the Kinesis stream dfr-cdc" in empty.out
    assert empty.out.endswith(CANARY_ITEM + "\nnothing to do: nothing of this fallback is left in AWS\n"
                              "  ! the host part did not drop the DSQL canary\n" + CANARY_NEXT), empty.out
    assert rendered_problems(empty.out, strict_width=True, tolerate=(), script=True) == [], empty.out
    done = run(teardown_script(canary="dropped"), tmp_path / "done", nothing)
    assert done.code == 0 and done.out.endswith("\n\nnothing to do: nothing of this fallback is left in AWS\n")


def test_the_canary_s_item_waits_for_the_host_s_role_and_reads_the_canary_interval(tmp_path: Path) -> None:
    """The host's role not recorded: its policies are not deleted (an item of their own), so they
    are there as far as the script knows, and the canary is not yet the DSQL admin role's: the host
    part comes first, as before the fix of R2-1-SECOND-AWS-RUN. The two reads are as far apart as
    the host part's watch: the configured canary interval and its margin."""
    ran = run(teardown_script(canary="unchecked", role=None), tmp_path, ACCOUNT, env={"TEARDOWN": "yes"})
    assert ran.code == 1 and "\nstopped at the host policies: the host's role was not recorded\n" in ran.err, ran.err
    assert "the host's policies are not deleted" in flat(ran.out) and "_dfr_canary" not in ran.out
    assert CANARY_ROW in ran.out.splitlines() and "dfr help m" not in ran.out + ran.err
    assert ran.out.index(CANARY_ROW) < ran.out.index("✓ the CDC stream"), ran.out
    assert rendered_problems(ran.out, strict_width=True, tolerate=(), script=True) == [], ran.out
    cfg = clone_config()
    slow = cfg.model_copy(update={"evidence": cfg.evidence.model_copy(update={"canary_interval_seconds": 60})})
    script = setup_forms.render_teardown(slow, SERVICE_CONFIG, record=record(canary="failed"))
    assert "run the first statement twice, 1m 5s apart:" in script
