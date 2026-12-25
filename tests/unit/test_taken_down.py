# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""After the fallback is taken down (the live test of 2026-12-25). ``dfr teardown`` and
``./dfr-run teardown`` had both finished and ``dfr`` said ``done: the fallback is taken down``;
``dfr status`` said ``error: this host may not read the target's secret`` with the clone's script as
its next step, which would make a new, billed clone. Every command whose open fails on such a host
says what ``dfr`` alone says of the teardown (``host_state.taken_down``), and a host configured again
for a new fallback keeps the failure's own words."""

from __future__ import annotations

import io
import json
import logging
import os
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from botocore.exceptions import ClientError

from dsql_fallback_replicator import host_state
from dsql_fallback_replicator import services as services_module
from dsql_fallback_replicator.cli import check_cmd, cutback_cmd, init_cmd, next_cmd, report, run_cmd, shadow_cmd, start_cmd, status_cmd
from dsql_fallback_replicator.cli.main import main
from dsql_fallback_replicator.cli.output import cells
from dsql_fallback_replicator.cli.teardown_cmd import TEARDOWN_FACTS, TEARDOWN_RECORD, TeardownRecord, record_json
from dsql_fallback_replicator.config import load_config
from dsql_fallback_replicator.config.model import ReplicatorConfig
from dsql_fallback_replicator.errors import ReplicatorError, TargetUnavailable
from dsql_fallback_replicator.meta.schema import StateStoreVersionError
from dsql_fallback_replicator.services import Services
from dsql_fallback_replicator.target.credentials import SecretPlace, secret_error

from .runnable_checks import rendered_problems
from .setup_harness import KINESIS
from .test_no_clone import DENIED, Aws
from .test_not_yet import service  # noqa: F401 - the fixture
from .test_reprepare_after_teardown import AGAIN, BEFORE, DONE, INSTANCE
from .test_start_flow import NEVER as UNIT_NEVER
from .test_start_flow import Runner, Units, kept, start

Service = tuple[ReplicatorConfig, Path]
SECRET = "arn:aws:secretsmanager:ap-northeast-2:111122223333:secret:app/fallback-AbCdEf"
GONE = "UNAVAILABLE  the fallback is taken down"
AWS_LEFT = [f"UNAVAILABLE  {next_cmd.AWS_PART_STATE}", "", f"next: [admin shell] {host_state.AWS_PART_NOTE}:",
            "    cd ~/dfr-setup && ./dfr-run teardown"]


def _denied() -> ReplicatorError:
    """The read of the clone's secret once the AWS part deleted the host's target policy."""
    answer: Any = {"Error": {"Code": "AccessDeniedException",
                             "Message": "User: arn:aws:sts::111122223333:assumed-role/dfr-host/i-0abc1234def567890 is "
                                        f"not authorized to perform: secretsmanager:GetSecretValue on resource: {SECRET} "
                                        "because no identity-based policy allows the secretsmanager:GetSecretValue action"}}
    return secret_error(ClientError(answer, "GetSecretValue"), SECRET,
                        SecretPlace(True, "target.credentials.secret_arn", None))


def _no_answer() -> ReplicatorError:
    return TargetUnavailable("cannot connect to the target app-fallback:3306 as dfr", why="timed out",
                             code="target_unreachable")


def _no_meta() -> ReplicatorError:
    return StateStoreVersionError("_dfr_meta does not exist on the target", action="init creates it")


FAILURES = [_denied, _no_answer, _no_meta]


class Closed(Services):
    """A target that no longer opens (``error``); its AWS answers for the Kinesis stream."""

    def __init__(self, state: Path, error: Callable[[], BaseException], aws: Any) -> None:
        super().__init__(aws=aws, resolver=None, state_dir=state)  # type: ignore[arg-type]
        self.error, self.opened = error, 0

    def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
        self.opened += 1
        raise self.error()


@pytest.fixture
def host(tmp_path: Path, service: Service, monkeypatch: pytest.MonkeyPatch) -> Service:  # noqa: F811
    """A host whose clone was made, then taken down at DONE (its configuration from before)."""
    _, path = service
    folder = path.with_name("config.d")
    folder.mkdir(exist_ok=True)
    clone = folder / "50-clone.yaml"
    clone.write_text("target:\n  host: app-fallback.cluster-abc.ap-northeast-2.rds.amazonaws.com\n")
    for file in (path, clone):
        os.utime(file, (BEFORE.timestamp(),) * 2)
    _record(tmp_path / "state", clone="app-fallback")
    monkeypatch.setenv("DFR_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(report, "HOST_CONFIG", str(path))
    return load_config(path, environ={}), path


def _record(state: Path, **changes: Any) -> None:
    values: dict[str, Any] = dict(
        host_done_at=DONE, by="jdoe", rolled_back=False, delete_clone=True, clone=None, original="app",
        region="ap-northeast-2", kinesis_stream_arn=KINESIS, cdc_stream_id=None, instance_id=INSTANCE, role=None)
    (state / TEARDOWN_RECORD).write_text(json.dumps(record_json(TeardownRecord(**{**values, **changes}))))


def _status(host: Service, state: Path, error: Callable[[], BaseException], aws: Any, **options: Any
            ) -> tuple[int, str, Closed]:
    cfg, path = host
    services, out = Closed(state, error, aws), io.StringIO()
    code = status_cmd.run_status(cfg, services, config_label=str(path), out=out, err=io.StringIO(), **options)
    return code, out.getvalue(), services


@pytest.mark.parametrize("error", FAILURES)
def test_status_says_the_fallback_is_taken_down(host: Service, tmp_path: Path,
                                                error: Callable[[], ReplicatorError]) -> None:
    """Both parts done: line 1 alone, exit 3, nothing that makes a clone."""
    code, text, _ = _status(host, tmp_path / "state", error, Aws(DENIED))
    assert (code, text) == (3, f"{GONE}\n")


@pytest.mark.parametrize("error", FAILURES)
def test_status_gives_the_aws_part_while_it_is_left(host: Service, tmp_path: Path,
                                                    error: Callable[[], ReplicatorError]) -> None:
    code, text, _ = _status(host, tmp_path / "state", error, Aws())
    assert code == 3 and text.splitlines() == AWS_LEFT, text
    assert rendered_problems(text, strict_width=True) == []


@pytest.mark.parametrize("error", FAILURES)
@pytest.mark.parametrize("aws,first", [(None, AWS_LEFT[0]), (DENIED, GONE)])
def test_the_wait_ends_at_once(host: Service, tmp_path: Path, error: Callable[[], ReplicatorError], aws: Any,
                               first: str) -> None:
    def never(seconds: float) -> None:
        raise AssertionError("it waited for a fallback that was taken down")

    code, text, _ = _status(host, tmp_path / "state", error, Aws(aws), wait=86_400.0, sleep=never)
    assert code == 3 and text.splitlines()[0] == first


def test_the_watch_the_json_and_verbose_say_it_too(host: Service, tmp_path: Path) -> None:
    state = tmp_path / "state"
    code, text, _ = _status(host, state, _denied, Aws(DENIED), watch=5.0, iterations=2, sleep=lambda _: None)
    assert code == 3 and text.count(GONE) == 2 and "clone" not in text
    code, text, _ = _status(host, state, _denied, Aws(DENIED), as_json=True)
    document = json.loads(text)
    assert code == document["exit_code"] == 3
    assert document["error"]["code"] == "taken_down" and document["error"]["what"] == "the fallback is taken down"
    assert "dfr-run" not in text
    code, text, _ = _status(host, state, _denied, Aws(DENIED), verbose=True)
    assert code == 3 and GONE in text and "may not read the target's secret" in " ".join(text.split())
    assert "dfr-run" not in text and all(cells(line) <= 76 for line in text.splitlines() if line != str(host[1]))


def test_a_watch_reads_the_aws_part_until_it_is_done(host: Service, tmp_path: Path) -> None:
    """A watch kept open over the AWS part: its state follows, then AWS is not read again."""
    aws = Aws()

    def sleep(_: float) -> None:
        aws.error = DENIED

    code, text, _ = _status(host, tmp_path / "state", _denied, aws, watch=5.0, iterations=4, sleep=sleep)
    assert [line for line in text.splitlines() if line.startswith("UNAVAILABLE")] == [AWS_LEFT[0], GONE, GONE, GONE]
    assert aws.calls == 2


@pytest.mark.parametrize("newer", ["configured again", "a new clone"])
def test_a_new_fallback_after_the_teardown_keeps_its_own_error(host: Service, tmp_path: Path, newer: str) -> None:
    """Configured again (V5), or a clone made since: a new fallback, whose refused secret is one."""
    _, path = host
    changed = path if newer == "configured again" else path.with_name("config.d") / "50-clone.yaml"
    os.utime(changed, (AGAIN.timestamp(),) * 2)
    with pytest.raises(ReplicatorError, match="may not read the target's secret"):
        _status(host, tmp_path / "state", _denied, Aws(DENIED))
    code, text, _ = _status(host, tmp_path / "state", _no_answer, Aws(DENIED))
    assert code == 3 and text.startswith("UNAVAILABLE  the target does not answer"), text


def test_without_a_teardown_nothing_is_read_and_the_error_stands(host: Service, tmp_path: Path) -> None:
    (tmp_path / "state" / TEARDOWN_RECORD).unlink()
    cfg, path = host
    aws = Aws()
    assert host_state.taken_down(cfg, _denied(), path, aws=aws, state_dir=tmp_path / "state") is None
    assert aws.calls == 0


def test_an_error_a_teardown_does_not_explain_stands(host: Service, tmp_path: Path) -> None:
    cfg, path = host
    aws = Aws(DENIED)
    for error in (ReplicatorError("a table is not mapped"),
                  StateStoreVersionError("_dfr_meta is at schema version 3; this replicator needs 9")):
        assert host_state.taken_down(cfg, error, path, aws=aws, state_dir=tmp_path / "state") is None
    assert aws.calls == 0


def test_a_host_part_that_stopped_and_a_canary_left_keep_dfr_s_words(host: Service, tmp_path: Path) -> None:
    state = tmp_path / "state"
    _record(state, clone="app-fallback", canary="failed")
    _, text, _ = _status(host, state, _denied, Aws())
    assert text.splitlines()[0].startswith("UNAVAILABLE  not yet: the DSQL canary is not dropped")
    assert text.splitlines()[-1] == "    dfr teardown"
    _, text, _ = _status(host, state, _denied, Aws(DENIED))
    assert text.splitlines() == [GONE, f"  ✗ {next_cmd.CANARY_LEFT}", "", f"next: [host] {next_cmd.CANARY_NOTE}:",
                                 f"    {next_cmd.CANARY_HELP.text}"]
    (state / TEARDOWN_FACTS).write_text("{}")
    _, text, _ = _status(host, state, _denied, Aws(DENIED))
    assert text.splitlines() == ["UNAVAILABLE  stopped at the teardown's host part", "",
                                 f"next: [host] {next_cmd.GO_ON_AGAIN}:", "    dfr teardown"]


def _check(cfg: ReplicatorConfig, path: Path, services: Services, out: io.StringIO) -> int:
    return check_cmd.run_full_check(cfg, services, config_label=str(path), out=out)


def _run_check(cfg: ReplicatorConfig, path: Path, services: Services, out: io.StringIO) -> int:
    return check_cmd.run_check(cfg, services, config_label=str(path), out=out)


def _init(cfg: ReplicatorConfig, path: Path, services: Services, out: io.StringIO) -> int:
    return init_cmd.run_init(cfg, services, config_label=str(path), out=out)


def _dry_run(cfg: ReplicatorConfig, path: Path, services: Services, out: io.StringIO) -> int:
    return shadow_cmd.run_shadow(cfg, services, config_label=str(path), out=out, seconds=1.0, records=1)


@pytest.mark.parametrize("command", [_check, _run_check, _dry_run])
@pytest.mark.parametrize("error", [_denied, _no_answer])
@pytest.mark.parametrize("aws", [None, DENIED])
def test_the_checks_say_it_too(host: Service, tmp_path: Path, command: Any, error: Callable[[], ReplicatorError],
                               aws: Any) -> None:
    cfg, path = host
    out = io.StringIO()
    code = command(cfg, path, Closed(tmp_path / "state", error, Aws(aws)), out)
    text = out.getvalue()
    assert code == 1 and "dfr-run clone" not in text and "secret" not in text, text
    assert rendered_problems(text, strict_width=True) == [], text
    if aws is None:
        assert "the AWS part of the teardown is not done" in text and text.endswith("./dfr-run teardown\n"), text
    else:
        assert "the fallback is taken down" in text.splitlines()[0] and "next:" not in text, text


def test_rollback_and_run_say_it_and_keep_their_refusal(host: Service, tmp_path: Path) -> None:
    cfg, path = host
    services = Closed(tmp_path / "state", _denied, Aws(DENIED))
    with pytest.raises(host_state.TakenDown) as found:
        cutback_cmd.run_cutback(cfg, services, options=cutback_cmd.CutbackOptions(mode="dry-run"), config_label=str(path),
                                out=io.StringIO())
    assert found.value.what == "the fallback is taken down" and found.value.commands == ()
    with pytest.raises(host_state.TakenDown) as stopped:
        run_cmd._run(cfg, services, stop=None, log=logging.getLogger("dfr-test"), heartbeat_interval=1.0, sentinel=None)  # type: ignore[arg-type]
    assert stopped.value.exit_code == 2 and not stopped.value.counts_as_crash       # systemd does not restart it


@pytest.mark.parametrize("words", [("verify",), ("shell", "target"), ("admin", "dlq"),
                                   ("rollback", "--dry-run")])
@pytest.mark.parametrize("left", [False, True])
def test_the_commands_that_print_an_error_say_it(host: Service, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                                 capsys: pytest.CaptureFixture[str], words: tuple[str, ...],
                                                 left: bool) -> None:
    _, path = host
    class Refused:
        def resolve(self, *args: Any, **kwargs: Any) -> Any:
            raise _denied()

    def default(cfg: ReplicatorConfig) -> Services:
        return Services(aws=Aws(None if left else DENIED), resolver=Refused())  # type: ignore[arg-type]

    monkeypatch.setattr(services_module, "default_services", default)
    monkeypatch.setattr("dsql_fallback_replicator.target.credentials.CredentialResolver.resolve", Refused.resolve)
    monkeypatch.setattr("dsql_fallback_replicator.cli.shell_cmd.find_mysql_client", lambda path: "/usr/bin/mysql")
    code = main([str(path), *words])
    said = capsys.readouterr()
    text = said.err + said.out
    first = "not yet: the AWS part of the teardown is not done" if left else "refused: the fallback is taken down"
    assert code != 0 and text.splitlines()[0] == first, text
    assert "dfr-run clone" not in text
    assert ("./dfr-run teardown" in text) is left and ("next:" in text) is left, text


@pytest.mark.parametrize("marked", [False, True])
def test_dfr_check_after_the_host_part_is_no_first_start(host: Service, tmp_path: Path,
                                                         monkeypatch: pytest.MonkeyPatch, marked: bool) -> None:
    """The clone still answers, without the _dfr_meta the host part dropped: dfr check gives the AWS
    part, not a first start, nor a rebuild from DSQL for the drop marker the host part leaves (the
    live run of 2026-12-25); dfr start's own child (``for_start``) reads on, as start judges it."""
    cfg, path = host

    class Opens(Closed):
        def open_target(self, cfg: ReplicatorConfig, *, admin: bool = False) -> Any:
            return io.StringIO()

    services = Opens(tmp_path / "state", _denied, Aws())
    monkeypatch.setattr(check_cmd, "startup_plan", lambda *args, **kwargs: SimpleNamespace(frozen=False))
    monkeypatch.setattr(check_cmd, "prepared", lambda plan: False)
    marker = SimpleNamespace(dropped_at=DONE, by="jdoe", frozen=False) if marked else None
    monkeypatch.setattr(check_cmd, "_standing_drop", lambda *args: (marker, None))
    out = io.StringIO()
    assert _check(cfg, path, services, out) == 1
    assert out.getvalue() == AWS_LEFT[0].removeprefix("UNAVAILABLE  ") + "\n" + "\n".join(AWS_LEFT[1:]) + "\n"

    def judged(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("init's checks were asked")

    monkeypatch.setattr(init_cmd, "init_report", judged)
    if marked:                              # start refuses the teardown before it asks this child
        return
    with pytest.raises(AssertionError, match="init's checks were asked"):
        check_cmd.full_check_report(cfg, services, config_label=str(path), for_start=True, again="start")


@pytest.mark.parametrize("left", [False, True])
def test_dfr_start_refuses_with_the_teardown_not_the_clone_s_script(host: Service, tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch,
                                                                    left: bool) -> None:
    """start's check child cannot open the target any more: start says bare dfr's teardown state."""
    cfg, path = host
    out = io.StringIO()
    code = check_cmd.run_check(cfg, Closed(tmp_path / "state", _denied, Aws(None if left else DENIED)),
                               config_label=str(path), out=out, as_json=True)
    assert json.loads(out.getvalue())["data"]["taken_down"] is True
    record = SimpleNamespace(host_done_at=DONE, by="jdoe")
    monkeypatch.setattr(start_cmd, "_records", lambda cfg, path, directory: (record, None))
    answer = (next_cmd.Next("teardown_aws_next", next_cmd.AWS_PART_STATE) if left
              else next_cmd.Next("taken_down", next_cmd.TAKEN_DOWN))
    monkeypatch.setattr(next_cmd, "teardown_answer", lambda ctx: answer)
    runner = Runner(run=(code, out.getvalue()))
    code, screen = start(runner, Units(UNIT_NEVER))
    assert code == 2 and runner.systemctl_calls == [] and len(runner.child_calls) == 1
    assert screen.splitlines()[0] == ("refused: the fallback is being taken down" if left
                                      else "refused: the fallback is taken down"), screen
    assert "dfr-run clone" not in screen + kept() and ("./dfr-run teardown" in screen) is left, screen
