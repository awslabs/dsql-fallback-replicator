# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""What a fatal exit of ``run`` leaves for the operator: the sentinel line, the log, SNS.

Seen in the UX review of a crash loop (a missing INSERT privilege, five exits):

- the sentinel recorded only "FatalApplyError: the target rejected a batch: mysql:1142", without
  the cause ("INSERT command denied to user ... for table orders");
- the JSON log had no event for a fatal exit, only "restart suppressed: sentinel written", and
  nothing for the exit-3 refusals after it; under systemd (no ``--debug``) an internal bug's
  traceback was lost;
- every counted exit sent the same "run stopped" mail, the fifth (after which systemd stops
  restarting) nothing distinctive, and a start check that failed sent none at all;
- a missing or older ``_dfr_meta`` after an upgrade without init counted as a crash and wrote
  the sentinel in about a minute; so did a missing stream identity.
"""

from __future__ import annotations

import io
import json
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pytest

from dsql_fallback_replicator.cli import run_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.config import ReplicatorConfig
from dsql_fallback_replicator.errors import ConfigError, ReplicatorError
from dsql_fallback_replicator.exit_codes import ExitCode
from dsql_fallback_replicator.host import ProcessIdentity
from dsql_fallback_replicator.logs import configure_logging
from dsql_fallback_replicator.meta import lease, schema, stream_identity
from dsql_fallback_replicator.sentinel import Sentinel, SentinelError
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.source.aws import KinesisStreamInfo

from .conftest import KINESIS_ARN

ME = ProcessIdentity("i-0aaaaaaaaaaaaaaaa", 4242, 1_800_000_000)
DENIED = ReplicatorError("the target rejected a batch: mysql:1142",
                         why="INSERT command denied to user 'dfr_run'@'10.0.1.5' for table 'orders'\n"
                             "batch of 120 records on shardId-000000000000",
                         action="Grant the replicator's account INSERT, UPDATE and DELETE on the replicated tables.")


class Db:
    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class Aws:
    def kinesis_stream(self, arn: str) -> KinesisStreamInfo:
        return KinesisStreamInfo(arn, "ACTIVE", datetime(2026, 10, 1, tzinfo=timezone.utc), 168)


class Sns:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str]] = []

    def publish(self, subject: str, message: str) -> None:
        self.messages.append((subject, message))


class FakeServices(Services):
    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        return Db()


@pytest.fixture
def cfg(minimal: dict[str, Any]) -> ReplicatorConfig:
    return ReplicatorConfig.model_validate({**minimal, "policy": {"crash_loop_limit": 3}})


def services(tmp_path: Path, sns: Optional[Sns] = None) -> Services:
    return FakeServices(aws=Aws(), resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                        state_dir=tmp_path, notifier_factory=lambda cfg: sns)


def start_checks_pass(monkeypatch: pytest.MonkeyPatch, cfg: ReplicatorConfig, *, version: Optional[int] = None,
                      identity: Any = True, error: Optional[BaseException] = None, **stored: Any) -> None:
    """run's start judgement against fakes (``test_startup_plan.patch_plan``): the schema is current
    (or at ``version``), not frozen, init passed on ``cfg``, replication started (a shard read a
    minute ago), the stream identity recorded (or not). Then taking the lease fails with ``error``: a
    fatal exit before replication exists."""
    from datetime import timedelta

    from .test_startup_plan import consumed, patch_plan, started

    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    recorded = (stream_identity.expected_identity(cfg, Aws().kinesis_stream(KINESIS_ARN)) if identity is True
                else identity or None)       # True: as init recorded it; False: none; else that one
    now = datetime.now(timezone.utc)
    stored.setdefault("identity", recorded)
    stored.setdefault("progress", {"shardId-000000000000": consumed(at=now - timedelta(minutes=1))})
    state = started(cfg, **stored)
    patch_plan(monkeypatch, state)
    if version is not None:
        monkeypatch.setattr(schema, "require_current", _REQUIRE_CURRENT)     # the real one, on this version
        monkeypatch.setattr(schema, "schema_version", lambda db: version)

    def acquire(*args: Any, **kwargs: Any) -> Any:
        raise error or AssertionError("the start checks were expected to stop run")

    monkeypatch.setattr(lease, "acquire", acquire)


_REQUIRE_CURRENT = schema.require_current


def run(cfg: ReplicatorConfig, services: Services,
        level: str = "INFO") -> tuple[Optional[BaseException], list[dict[str, Any]]]:
    stream = io.StringIO()
    try:
        run_cmd.run_replicator(cfg, services, stop=threading.Event(), log=configure_logging(level, stream))
    except BaseException as exc:  # noqa: BLE001 - the test inspects what run raised
        return exc, [json.loads(line) for line in stream.getvalue().splitlines()]
    return None, [json.loads(line) for line in stream.getvalue().splitlines()]


def test_the_sentinel_line_has_the_cause_and_a_time_journalctl_takes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                    cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=DENIED)
    for _ in range(3):
        raised, _ = run(cfg, services(tmp_path))
        assert raised is DENIED
    sentinel = services(tmp_path).sentinel(cfg)
    line = sentinel.sentinel_path.read_text(encoding="utf-8")
    assert re.fullmatch(r"3 consecutive fatal exits, the last at \d{4}-\d\d-\d\d \d\d:\d\d:\d\d UTC: "
                        r"ReplicatorError: the target rejected a batch: mysql:1142 — INSERT command denied to user "
                        r"'dfr_run'@'10\.0\.1\.5' for table 'orders'\n", line), line
    assert sentinel.detail() == line.strip()
    raised, _ = run(cfg, services(tmp_path))
    assert isinstance(raised, SentinelError) and "INSERT command denied" in (raised.why or "")


def test_each_fatal_exit_is_one_error_event_and_the_refusal_after_is_logged(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=DENIED)
    _, logs = run(cfg, services(tmp_path))
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert stopped["level"] == "ERROR"
    assert {k: stopped[k] for k in ("kind", "error", "why", "action", "consecutive_fatal", "limit")} == {
        "kind": "ReplicatorError", "error": DENIED.what, "why": DENIED.why, "action": DENIED.action,
        "consecutive_fatal": 1, "limit": 3}
    assert "traceback" not in stopped                       # only at DEBUG
    _, logs = run(cfg, services(tmp_path))
    _, logs = run(cfg, services(tmp_path))
    assert [e["msg"] for e in logs if e["level"] == "ERROR"] == ["the replicator stopped after a fatal error",
                                                                 "restart suppressed: sentinel written"]
    raised, logs = run(cfg, services(tmp_path))
    assert isinstance(raised, SentinelError)
    [refused] = logs
    assert refused["level"] == "ERROR" and refused["msg"] == \
        "the replicator refuses to start: restarts are suppressed by the sentinel"
    assert "INSERT command denied" in refused["why"] and "--reset-crash-limit" not in refused["action"]
    assert refused["commands"].startswith("dfr logs --since '")
    assert refused["commands"].endswith("', then dfr start")          # S30: dfr start clears the sentinel


def test_an_internal_error_keeps_its_traceback_in_the_log_at_debug(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                  cfg: ReplicatorConfig) -> None:
    """Under systemd run has no --debug: the traceback of an internal bug was lost."""
    start_checks_pass(monkeypatch, cfg, error=KeyError("shardId-000000000007"))
    _, logs = run(cfg, services(tmp_path), level="DEBUG")
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert stopped["kind"] == "KeyError" and stopped["action"] == run_cmd.UNEXPECTED_ACTION
    assert "Traceback (most recent call last)" in stopped["traceback"] and "KeyError" in stopped["traceback"]


def test_a_bug_writes_its_crash_file_and_the_event_and_the_notice_name_it(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig, crash_directory: Path) -> None:
    """Rank 3 of the 2026-12-09 CLI benchmark: under systemd the traceback was kept only at DEBUG,
    so the first occurrence of a bug was lost, and the note asked to switch to DEBUG. Now the
    crash file, always (STYLE rule 32), named in the event and the notice."""
    start_checks_pass(monkeypatch, cfg, error=KeyError("shardId-000000000007"))
    sns = Sns()
    raised, logs = run(cfg, services(tmp_path, sns))
    [path] = list(crash_directory.iterdir())
    assert re.fullmatch(r"\d{8}-\d{4}-run\.txt", path.name) and path.stat().st_mode & 0o777 == 0o640
    assert "KeyError: 'shardId-000000000007'" in path.read_text()
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert stopped["trace"] == str(path) and "traceback" not in stopped          # the traceback: DEBUG only
    assert stopped["action"] == run_cmd.UNEXPECTED_ACTION == (
        "a bug in dfr: attach the trace file the log names (trace) and what dfr --version --verbose prints to a GitHub issue")
    [(subject, message)] = sns.messages
    assert subject == "dfr str-abc123: replication stopped (fatal exit 1 of 3)"
    told = message.split("\n\n")[1].splitlines()
    assert told[1:] == ["error: 'shardId-000000000007'", f"trace: {path}", f"action: {run_cmd.UNEXPECTED_ACTION}"]
    # main reports the same exception: the same file, no second one.
    from dsql_fallback_replicator import crash

    assert isinstance(raised, KeyError) and crash.write(raised).path == str(path)
    assert len(list(crash_directory.iterdir())) == 1
    # The notice of the exit that writes the sentinel names it too.
    run(cfg, services(tmp_path, sns))
    run(cfg, services(tmp_path, sns))
    assert sns.messages[-1][0] == "dfr str-abc123: restarts suppressed" and f"\ntrace: {path}\n" in sns.messages[-1][1]


def test_an_error_run_explains_writes_no_crash_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                   cfg: ReplicatorConfig, crash_directory: Path) -> None:
    start_checks_pass(monkeypatch, cfg, error=DENIED)
    sns = Sns()
    _, logs = run(cfg, services(tmp_path, sns))
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert "trace" not in stopped and not crash_directory.exists()
    assert "trace:" not in sns.messages[0][1]


def test_fatal_exits_are_notified_with_their_count_and_the_last_as_suppressed(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """A start check that fails sent nothing before: replication, which held the notifier, did not
    exist yet."""
    start_checks_pass(monkeypatch, cfg, error=DENIED)
    sns = Sns()
    for _ in range(3):
        run(cfg, services(tmp_path, sns))
    subjects = [subject for subject, _ in sns.messages]
    assert subjects == ["dfr str-abc123: replication stopped (fatal exit 1 of 3)",
                        "dfr str-abc123: replication stopped (fatal exit 2 of 3)",
                        "dfr str-abc123: restarts suppressed"]
    first = sns.messages[0][1]
    assert "error: the target rejected a batch: mysql:1142" in first and "INSERT command denied" in first
    assert "after 3 in a row it stops restarting" in first
    last = sns.messages[-1][1]
    assert "INSERT command denied" in last and "--since" in last
    # The commands of the notice each on a line of their own (D1), after next:.
    # next: always says where (the 2026-12-18 redesign): [host].
    assert ("\nnext: [host] the log has the error; fix it, then let systemd start the replicator again:\n"
            "    dfr logs --since '") in last
    # dfr logs pages, so dfr start is a block of its own under then: (the asking-last rule).
    assert "'\nthen: start replication:\n    dfr start\n" in last and "--reset-crash-limit" not in last
    run(cfg, services(tmp_path, sns))                      # refused with exit 3: nothing more to say
    assert len(sns.messages) == 3


def test_sns_out_of_reach_does_not_replace_the_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                     cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, error=DENIED)

    class Down:
        def publish(self, subject: str, message: str) -> None:
            raise OSError("connect timeout on endpoint URL: https://sns.ap-northeast-2.amazonaws.com/")

    broken = FakeServices(aws=Aws(), resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                          state_dir=tmp_path, notifier_factory=lambda cfg: Down())
    raised, logs = run(cfg, broken)
    assert raised is DENIED
    assert [e["msg"] for e in logs][-1] == "SNS notification failed"


@pytest.mark.parametrize("version", [0, 1, 99], ids=["missing", "older", "newer"])
def test_a_missing_or_older_state_store_is_a_configuration_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                 cfg: ReplicatorConfig, version: int) -> None:
    """After an upgrade without init (or a downgrade). Exit 2: systemd does not restart it, and
    restarting cannot fix it."""
    start_checks_pass(monkeypatch, cfg, version=version)
    for _ in range(4):
        raised, _ = run(cfg, services(tmp_path))
        assert isinstance(raised, ConfigError) and raised.exit_code == ExitCode.CONFIG_ERROR, raised
        assert "systemd does not restart the replicator" in (raised.action or "") and (raised.commands or version == 99)
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0
    # Other commands keep their exit code 1.
    with pytest.raises(schema.StateStoreVersionError) as caught:
        schema.require_current(Db())  # type: ignore[arg-type]
    assert caught.value.exit_code == ExitCode.RUNTIME_ERROR


def test_a_missing_stream_identity_is_a_configuration_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                           cfg: ReplicatorConfig) -> None:
    start_checks_pass(monkeypatch, cfg, identity=False)
    raised, _ = run(cfg, services(tmp_path))
    assert isinstance(raised, ConfigError) and raised.what == "init has not recorded the stream identity"
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0


# --------------------------------------------------------------------------- the sentinel by hand


def test_clearing_the_sentinel_says_what_comes_next(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                   capsys: pytest.CaptureFixture[str], minimal: dict[str, Any]) -> None:
    """Clearing does not start run; the operator also has to start the service."""
    import yaml

    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(minimal), encoding="utf-8")
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    sentinel = Sentinel.for_config(ReplicatorConfig.model_validate(minimal), tmp_path / "state")
    for _ in range(sentinel.limit):
        sentinel.record_fatal("ReplicatorError: boom")
    # Without a terminal it previews (S5): nothing is cleared, exit 2.
    assert main([str(path), "run", "--reset-crash-limit"]) == ExitCode.CONFIG_ERROR
    # The 2026-12-18 redesign: line 1 says why nothing changed; what it would remove follows it.
    out = capsys.readouterr().out
    assert out.startswith("dry run: nothing changed (no terminal to ask in)\n  remove"), out
    assert "run --reset-crash-limit: restarts are" not in out, out
    assert sentinel.sentinel_path.exists()
    assert main([str(path), "run", "--reset-crash-limit", "--yes"]) == ExitCode.OK
    # Line 1 says what it did (the sentinel's path is the record's), then the start: clearing does
    # not start run.
    assert capsys.readouterr().out.splitlines() == [
        "done: the restart stop is cleared",
        "",                                             # one blank line before next: (R-D)
        "next: [host] start replication again:",
        "    dfr start"]
    assert not sentinel.sentinel_path.exists()
    assert main([str(path), "run", "--reset-crash-limit", "--yes"]) == ExitCode.OK
    assert capsys.readouterr().out.splitlines() == ["nothing to do: no restart stop is set"]


def test_a_sentinel_of_another_user_is_not_an_internal_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The state directory belongs to the service user. Clearing it as someone else said
    "unexpected internal error (PermissionError) ... bug report"."""
    sentinel = Sentinel(tmp_path, "inst", limit=1)
    sentinel.record_fatal("ReplicatorError: boom")

    def denied(self: Path, *args: Any, **kwargs: Any) -> Any:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "unlink", denied)
    with pytest.raises(ReplicatorError) as cleared:
        sentinel.clear()
    assert "cannot be removed" in cleared.value.what
    assert "PermissionError: Permission denied" in (cleared.value.why or "")
    assert "service user" in (cleared.value.action or "") and "dfr wrapper" in (cleared.value.action or "")
    assert "`" not in (cleared.value.action or "")
    monkeypatch.setattr(Path, "read_text", denied)
    with pytest.raises(SentinelError) as checked:
        sentinel.check()
    assert "cannot be read" in checked.value.what and "service user" in (checked.value.action or "")
    assert sentinel.detail() is None                     # status only loses the detail


def test_a_fatal_exit_systemd_does_not_restart_does_not_promise_a_restart(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """A counted error with exit code 2 (none of run's own: they are ConfigErrors, not counted)."""
    drained = ReplicatorError("the CDC stream failed; every record it delivered has been applied",
                              exit_code=ExitCode.CONFIG_ERROR)
    start_checks_pass(monkeypatch, cfg, error=drained)
    sns = Sns()
    run(cfg, services(tmp_path, sns))
    [(subject, body)] = sns.messages
    assert subject == "dfr str-abc123: replication stopped"
    assert "exit code 2: systemd does not restart it" in body and "fatal exit 1 of" not in body


# --------------------------------------------------------------------------- once replication runs, and the watchdog


class FakeWatch:
    def add(self, activity: Any) -> Any:
        return activity


class FakeReplication:
    """Replication as run drives it: started, ticked until ``tick`` raises, stopped. A notice
    through its queue would go to the same notifier, as the real one's does."""

    def __init__(self, cfg: ReplicatorConfig, *, notifier: Any, failure: BaseException, **kwargs: Any) -> None:
        self.cfg, self.notifier, self.failure = cfg, notifier, failure
        self.watch = FakeWatch()
        self.stop_event = threading.Event()
        self.stopped = False

    def start(self, db: Any, *, catalogs: Any = None) -> None:
        pass

    def tick(self) -> None:
        raise self.failure

    def notify(self, subject: str, message: str) -> None:
        if self.notifier is not None:
            self.notifier.publish(subject, message)

    def stop(self) -> None:
        self.stopped = True


def replicating(monkeypatch: pytest.MonkeyPatch, cfg: ReplicatorConfig, failure: BaseException) -> None:
    """run's start checks pass, the lease is taken, and replication fails with ``failure``."""
    start_checks_pass(monkeypatch, cfg)
    monkeypatch.setattr(lease, "acquire", lambda *args, **kwargs: lease.Decision.TAKE_FREE)
    monkeypatch.setattr(lease, "release", lambda db, owner: True)
    monkeypatch.setattr(run_cmd, "Replication", lambda cfg, **kwargs: FakeReplication(cfg, failure=failure, **kwargs))


def run_replicating(cfg: ReplicatorConfig, services: Services) -> tuple[Optional[BaseException], list[dict[str, Any]]]:
    stream = io.StringIO()
    try:
        run_cmd.run_replicator(cfg, services, stop=threading.Event(), log=configure_logging("INFO", stream),
                               heartbeat_interval=0.01)
    except BaseException as exc:  # noqa: BLE001 - the test inspects what run raised
        return exc, [json.loads(line) for line in stream.getvalue().splitlines()]
    return None, [json.loads(line) for line in stream.getvalue().splitlines()]


def replicating_services(tmp_path: Path, sns: Sns) -> Services:
    return FakeServices(aws=Aws(), resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                        state_dir=tmp_path, notifier_factory=lambda cfg: sns, kinesis_factory=lambda cfg: None,
                        metrics_factory=lambda cfg: None)


def test_a_fatal_error_of_running_replication_is_notified_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                               cfg: ReplicatorConfig) -> None:
    """The count's notice replaces the plain "replication stopped" of a running replication, not adds to it."""
    replicating(monkeypatch, cfg, DENIED)
    sns = Sns()
    made: list[FakeReplication] = []
    monkeypatch.setattr(run_cmd, "Replication",
                        lambda cfg, **kwargs: made.append(FakeReplication(cfg, failure=DENIED, **kwargs)) or made[-1])
    raised, logs = run_replicating(cfg, replicating_services(tmp_path, sns))
    assert raised is DENIED and made[0].stop_event.is_set() and made[0].stopped
    assert [subject for subject, _ in sns.messages] == ["dfr str-abc123: replication stopped (fatal exit 1 of 3)"]
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped after a fatal error"]
    assert stopped["consecutive_fatal"] == 1


def test_an_outage_of_running_replication_keeps_its_plain_notice(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                                 cfg: ReplicatorConfig) -> None:
    from dsql_fallback_replicator.errors import TargetUnavailable

    replicating(monkeypatch, cfg, TargetUnavailable("the target cannot be reached"))
    sns = Sns()
    run_replicating(cfg, replicating_services(tmp_path, sns))
    [(subject, body)] = sns.messages
    assert subject == "dfr str-abc123: replication stopped" and "stopped: the target cannot be reached" in body
    assert services(tmp_path).sentinel(cfg).consecutive_fatal == 0


def test_a_start_check_systemd_does_not_restart_is_notified_and_logged_as_an_error(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """After an upgrade without init run now exits 2, which systemd does not restart: before,
    nothing said the fallback was down."""
    start_checks_pass(monkeypatch, cfg, version=1)
    sns = Sns()
    raised, logs = run(cfg, services(tmp_path, sns))
    assert isinstance(raised, ConfigError)
    [(subject, body)] = sns.messages
    assert subject == "dfr str-abc123: replication stopped (not restarted)"
    assert "exit code 2, which systemd does not restart" in body
    # One way (batch C's review, C-2): the notice an upgraded build's restart sends says so too.
    # No GLUE (a control character) in a mailed notice; next: says where it runs.
    assert "\x1f" not in body
    assert ("next: [host] init migrates the state store, one way: an older version cannot read it after; then start "
            "replication (systemd does not restart the replicator after this):\n    dfr init\nthen: start replication:\n"
            "    dfr start") in body
    [stopped] = [e for e in logs if e["msg"] == "the replicator stopped; not counted as a crash"]
    assert stopped["level"] == "ERROR" and stopped["exit_code"] == 2
    # A start that systemd restarts (another instance holds the lease) stays a warning, unannounced.
    start_checks_pass(monkeypatch, cfg, error=lease.LeaseHeldError("the lease is held by i-0bbb:7:1"))
    sns.messages.clear()
    _, logs = run(cfg, services(tmp_path, sns))
    assert sns.messages == []
    assert [e["level"] for e in logs if e["msg"] == "the replicator stopped; not counted as a crash"] == ["WARNING"]


def test_the_exit_notice_does_not_hold_up_the_exit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                  cfg: ReplicatorConfig) -> None:
    """systemd's TimeoutStopSec runs from STOPPING=1, and the SNS client retries for about 45 s
    against an endpoint out of reach: a SIGKILL then lost the notice and the error block."""
    import time

    start_checks_pass(monkeypatch, cfg, error=DENIED)
    monkeypatch.setattr(run_cmd, "EXIT_NOTICE_SECONDS", 0.2)
    release = threading.Event()

    class Hanging:
        def publish(self, subject: str, message: str) -> None:
            release.wait(10)

    hanging = FakeServices(aws=Aws(), resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                           state_dir=tmp_path, notifier_factory=lambda cfg: Hanging())
    started = time.monotonic()
    raised, logs = run(cfg, hanging)
    release.set()
    assert raised is DENIED and time.monotonic() - started < 2
    assert logs[-1]["msg"] == "SNS notification not sent in time; the replicator exits without waiting"


def test_a_watchdog_exit_at_the_limit_is_logged_and_notified_like_any_fatal_exit(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cfg: ReplicatorConfig) -> None:
    """The stall exit wrote the sentinel with no event and no notice: the fifth exit, after which
    systemd stops restarting, said nothing, and the log said "systemd restarts run"."""
    from dsql_fallback_replicator.supervisor.watchdog import Stall

    monkeypatch.delenv("NOTIFY_SOCKET", raising=False)
    exits: list[int] = []
    sns = Sns()
    stalling = FakeServices(aws=Aws(), resolver=None, identity_factory=lambda: ME,  # type: ignore[arg-type]
                            state_dir=tmp_path, notifier_factory=lambda cfg: sns, hard_exit=exits.append)
    sentinel = stalling.sentinel(cfg)
    for _ in range(sentinel.limit - 1):
        sentinel.record_fatal("ProgressStalled: progress stalled in dfr-worker-0 (apply batch) for 301s")
    stream = io.StringIO()
    run_cmd._stall_exit(cfg, stalling, sentinel, configure_logging("INFO", stream),
                        Stall("dfr-worker-0", "apply batch", 301.4))
    logs = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert exits == [ExitCode.RUNTIME_ERROR]
    assert [e["msg"] for e in logs] == ["the replicator stopped after a fatal error", "restart suppressed: sentinel written"]
    assert logs[0]["kind"] == "ProgressStalled" and logs[0]["consecutive_fatal"] == 3 and logs[0]["limit"] == 3
    assert [subject for subject, _ in sns.messages] == ["dfr str-abc123: restarts suppressed"]
    assert re.search(r"UTC: ProgressStalled: progress stalled in dfr-worker-0 \(apply batch\) for 301s — no progress "
                     r"and no known wait for longer than concurrency\.watchdog_seconds", sentinel.detail() or "")


def test_an_unreadable_sentinel_is_refused_as_such(monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
                                                   cfg: ReplicatorConfig) -> None:
    """Exit 3 as well, but not logged as restarts suppressed: there may be no sentinel at all."""
    from dsql_fallback_replicator.sentinel import SentinelUnreadable

    sentinel = services(tmp_path).sentinel(cfg)
    sentinel.sentinel_path.write_text("x\n", encoding="utf-8")

    def denied(self: Path, *args: Any, **kwargs: Any) -> Any:
        raise PermissionError(13, "Permission denied", str(self))

    monkeypatch.setattr(Path, "read_text", denied)
    raised, logs = run(cfg, services(tmp_path))
    assert isinstance(raised, SentinelUnreadable) and raised.exit_code == ExitCode.SENTINEL
    assert [e["msg"] for e in logs] == ["the replicator refuses to start: the sentinel cannot be read"]
